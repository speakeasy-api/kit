//! Client state: the transcript, live tool activity, and key handling.

use std::{
    cmp::Reverse,
    collections::{BTreeSet, HashMap, HashSet, VecDeque},
    ops::Range,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};

#[cfg(any(test, target_os = "linux"))]
use std::ffi::OsStr;
#[cfg(any(target_os = "macos", target_os = "linux"))]
use std::process::{Command, Stdio};

use agent_client_protocol::schema::MaybeUndefined;
use agent_client_protocol::v2::schema::{
    AuthMethodTerminal, StateUpdate, StopReason, ToolCallStatus, ToolKind,
};
use crossterm::event::{
    KeyCode, KeyEvent, KeyEventKind, KeyModifiers, MouseButton, MouseEvent, MouseEventKind,
};
use ratatui::{layout::Rect, text::Line};
use unicode_segmentation::UnicodeSegmentation;

use super::attachment::{
    MaterializedImage, RetainedAttachmentFiles, SessionAttachmentCache, TemporaryAttachment,
};
use kit_core::events::{GenerationOutcome, HarnessVendor, RuntimeEvent, SubagentStatus};
use kit_core::file_search::FileMatch;

const MAX_TOOL_OUTPUT_LINES: usize = 5_000;
pub(super) const MAX_TOOL_OUTPUT_ROWS: usize = 400;
pub(super) const MAX_TOOL_IMAGES: usize = 32;
const MAX_IMAGE_BASE64_BYTES: usize = 14 * 1024 * 1024;
const MAX_IMAGE_SOURCE_BYTES: usize = 10 * 1024 * 1024;
pub(super) const MAX_RETAINED_IMAGE_SOURCE_BYTES: usize = 32 * 1024 * 1024;

use super::{
    command::{self, Command as SlashCommand, Parsed, known_token, parse},
    editor::Editor,
    markdown,
};

mod focus;
mod recovery;
mod subagent_sessions;
pub use focus::ChildView;

/// Everything the client learns from the agent or its own runtime channel.
#[derive(Debug)]
pub enum Update {
    /// Live ACP feedback, never a transcript block.
    Notice(String),
    HookNotice(String),
    TurnFailure(String),
    SubagentSession {
        root: String,
        notification: Box<super::UpdateSessionNotification>,
    },
    Elicitation(super::elicitation_requests::Pending),
    GatewayRecovery(crate::recovery::Event),
    ChildSteerFinished {
        id: String,
        generation: u64,
        result: Result<(), String>,
    },
    /// The actual dynamically allocated A2A listen address.
    A2aAddress(String),
    /// Result of listing sessions without blocking the terminal event loop.
    SessionCatalog(Result<Vec<kit_core::session::CatalogEntry>, String>),
    FileMatches {
        revision: u64,
        result: Result<Vec<FileMatch>, String>,
    },
    SessionTitle {
        session_id: String,
        title: Option<String>,
    },
    /// Result of changing one session's custom display name.
    SessionRenamed {
        session_id: String,
        display_name: Option<String>,
        result: Result<Option<String>, String>,
    },
    /// The request settled; only session updates supply transcript content and placement.
    PromptSettled {
        id: super::wire::RequestId,
        result: Result<super::wire::MessageId, agent_client_protocol::Error>,
    },
    /// A user message delivered or replayed by the agent.
    UserMessage {
        id: String,
        text: String,
        images: Vec<UserImage>,
        append: bool,
    },
    /// A bounded worker request from an internal image-placeholder click.
    OpenUserImage(UserImage),
    /// Agent prose, either appended as a chunk or replaced by an upsert.
    AgentMessage {
        id: String,
        text: String,
        append: bool,
    },
    /// A structured assistant image, kept separate from surrounding prose.
    AgentImage {
        id: String,
        image: UserImage,
        append: bool,
    },
    /// Atomic replacement of an assistant message with ordered content parts.
    AgentParts {
        id: String,
        parts: Vec<AgentPart>,
    },
    /// Agent reasoning, either appended as a chunk or replaced by an upsert.
    AgentThought {
        id: String,
        text: String,
        append: bool,
    },
    /// A tool call was announced.
    ToolStarted {
        id: String,
        title: String,
        kind: ToolKind,
        script: Option<String>,
        backgrounded: bool,
    },
    /// A patchable ACP v2 tool call update or content chunk.
    ToolPatched {
        id: String,
        title: Option<String>,
        kind: Option<ToolKind>,
        status: Option<ToolCallStatus>,
        script: Option<String>,
        output: Option<Vec<String>>,
        images: Option<Vec<UserImage>>,
        append_output: bool,
        intent: Option<Option<String>>,
        backgrounded: bool,
    },
    /// ACP parent identity; absence of this update preserves the relationship.
    ToolParent {
        id: String,
        parent: Option<String>,
    },
    /// ACP session cursor announcement or capability patch.
    SessionCursor {
        cursor_id: String,
        anchor: Option<ForkCursorAnchor>,
        forkable: Option<bool>,
    },
    /// Agent-advertised slash commands for one session.
    AvailableCommands {
        session_id: String,
        commands: Vec<SlashCommand>,
    },
    /// Full session configuration snapshot.
    ConfigOptions(Vec<agent_client_protocol::v2::schema::SessionConfigOption>),
    /// Context window accounting.
    Usage {
        used: u64,
        size: u64,
        cost: MaybeUndefined<agent_client_protocol::v2::schema::Cost>,
    },
    /// The authoritative ACP v2 foreground lifecycle, preserved from the wire.
    State(StateUpdate),
    /// A nested tool call started or finished inside a compose run.
    Runtime(RuntimeEvent),
    /// A diagnostic line from the agent process.
    Log(String),
    /// The ACP process exited while work could still be active.
    ProcessExited(String),
}

fn valid_cost(cost: &agent_client_protocol::v2::schema::Cost) -> bool {
    cost.amount.is_finite()
        && cost.amount >= 0.0
        && cost.currency.len() == 3
        && cost.currency.bytes().all(|byte| byte.is_ascii_uppercase())
}

/// Latest provider-reported occupancy of the main model's context window.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ContextUsage {
    pub used: u64,
    pub size: u64,
}

#[derive(Clone)]
pub struct CodeHit {
    pub block: usize,
    pub range: Range<usize>,
}

/// A display row's tags: owning tool call, fenced-code content, the logical
/// source line it was wrapped from, and source whitespace removed before this
/// row. The latter lets copy distinguish word wraps from hard token wraps.
pub(super) type CachedTranscriptRow = (Line<'static>, TranscriptTag, super::wrap::RowLinks, String);

/// A drag selection over the transcript, in absolute display-line coordinates
/// so it stays anchored to content while the transcript scrolls. Both cells
/// are inclusive; `anchor` is where the drag began.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Selection {
    pub anchor: (usize, usize),
    pub head: (usize, usize),
}

impl Selection {
    /// The selection's cells in reading order, both ends inclusive.
    pub fn ordered(&self) -> ((usize, usize), (usize, usize)) {
        if self.anchor <= self.head {
            (self.anchor, self.head)
        } else {
            (self.head, self.anchor)
        }
    }
}

/// What the event loop should do after a key press.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ModelChoice {
    pub id: String,
    pub provider: String,
    pub model: String,
}

pub struct ModelSwitch {
    pub id: u64,
    pub choice: ModelChoice,
    pub save_defaults: bool,
    pub warning: Option<kit_core::protocols::acp::model_switch::Warning>,
    pub selected: usize,
    pub cancelling: bool,
}

/// A row on the model dialog's provider page.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProviderRow<'a> {
    pub name: &'a str,
    /// Set for providers without models until the user signs in.
    pub login: Option<&'a AuthMethodTerminal>,
}

/// A sign-in started from the provider page, resumed on its models afterward.
struct ProviderLogin {
    provider: String,
    save_defaults: bool,
}

pub struct ModelDialog {
    pub query: String,
    pub selected: usize,
    pub save_defaults: bool,
    /// `None` shows the provider page; `Some` shows that provider's models.
    pub provider: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EffortChoice {
    pub id: String,
    pub name: String,
}

pub struct EffortDialog {
    pub selected: usize,
    pub save_defaults: bool,
}

pub struct SessionDialog {
    pub selected: usize,
    pub rename: Option<SessionRename>,
}

pub enum SessionRename {
    Editing(String),
    ConfirmClear,
    Clearing { previous_title: Option<String> },
    Saving,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ForkCursorAnchor {
    BeforeUserMessage(String),
    AfterAgentMessage(String),
    AfterToolCall(String),
    Other,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionCursor {
    pub cursor_id: String,
    pub anchor: ForkCursorAnchor,
    pub forkable: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ForkPointFilter {
    Prompts,
    All,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ForkPointDialog {
    pub filter: ForkPointFilter,
    pub query: String,
    pub selected: usize,
    pub selected_cursor_id: Option<String>,
    pub parked_draft: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct ForkPointCandidate {
    pub cursor_id: String,
    pub anchor: ForkCursorAnchor,
    pub role: &'static str,
    pub glyph: &'static str,
    pub preview: String,
    pub search_text: String,
    pub is_failed_tool: bool,
}

#[derive(Clone, Debug)]
pub struct PendingForkCheckout {
    pub cursor_id: String,
    pub anchor_preview: String,
    pub initial_prompt: String,
    pub initial_attachments: Vec<Attachment>,
    pub parked_draft: String,
    pub parked_attachments: Vec<Attachment>,
    pub revoked: bool,
}

pub struct FilePickerDialog {
    pub query_range: Range<usize>,
    pub revision: u64,
    pub activation: u64,
    pub selected: usize,
    pub matches: Vec<FileMatch>,
    pub status: FilePickerStatus,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FilePickerStatus {
    Loading,
    Ready,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AttachmentKind {
    Image,
    Audio,
}

#[derive(Clone, Debug)]
pub struct Attachment {
    pub path: PathBuf,
    pub placeholder: String,
    pub mime_type: &'static str,
    pub kind: AttachmentKind,
    pub size: u64,
    pub(super) temporary: Option<Arc<TemporaryAttachment>>,
    pub(super) inline_data: Option<String>,
}

impl PartialEq for Attachment {
    fn eq(&self, other: &Self) -> bool {
        self.path == other.path
            && self.placeholder == other.placeholder
            && self.mime_type == other.mime_type
            && self.kind == other.kind
            && self.size == other.size
            && self.inline_data == other.inline_data
    }
}

impl Eq for Attachment {}

impl Attachment {
    pub(super) fn clipboard_image(temporary: Arc<TemporaryAttachment>, size: u64) -> Self {
        Self {
            path: temporary.path().to_path_buf(),
            temporary: Some(temporary),
            placeholder: String::new(),
            mime_type: "image/png",
            kind: AttachmentKind::Image,
            size,
            inline_data: None,
        }
    }
}

fn attachment_number(attachment: &Attachment) -> Option<usize> {
    attachment
        .placeholder
        .strip_suffix(']')
        .and_then(|placeholder| placeholder.rsplit_once('#'))
        .and_then(|(_, number)| number.parse().ok())
}

fn max_attachment_number(text: &str) -> Option<usize> {
    ["[Image #", "[Audio #"]
        .into_iter()
        .flat_map(|prefix| text.match_indices(prefix))
        .filter_map(|(start, prefix)| {
            let (number, target) = text[start + prefix.len()..].split_once("](")?;
            let (uri, _) = target.split_once(')')?;
            uri.starts_with("file://")
                .then(|| number.parse().ok())
                .flatten()
        })
        .max()
}

fn replace_image_uri_on_line(
    text: &mut String,
    line: usize,
    source_uri: Option<&str>,
    local_uri: Option<&str>,
) -> Option<Range<usize>> {
    let start = if line == 0 {
        0
    } else if let Some((index, _)) = text.match_indices('\n').nth(line - 1) {
        index + 1
    } else {
        return None;
    };
    let end = text[start..]
        .find('\n')
        .map_or(text.len(), |offset| start + offset);
    let Some(source_uri) = source_uri else {
        // URI-less image blocks get their own generated placeholder line during
        // translation. Link only that label, never arbitrary neighboring text.
        let label = &text[start..end];
        if let Some(number) = label
            .strip_prefix("[Image #")
            .and_then(|label| label.strip_suffix(']'))
            && !number.is_empty()
            && number.bytes().all(|byte| byte.is_ascii_digit())
        {
            if let Some(local_uri) = local_uri {
                text.insert_str(end, &format!("({local_uri})"));
            }
            return Some(start..end);
        }
        return None;
    };
    let destination = markdown::image_label_link_destinations(&text[start..end])
        .into_iter()
        .find_map(|(range, uri)| (uri == source_uri).then_some(range));
    if let Some(destination) = destination {
        let destination = start + destination.start..start + destination.end;
        let label_end = destination.start - 1;
        let label_start = text[start..label_end].rfind('[')? + start;
        if let Some(local_uri) = local_uri {
            text.replace_range(destination, local_uri);
        } else {
            // Remove the complete `](destination)` suffix, leaving the label as plain text.
            text.replace_range(destination.start - 2..destination.end + 1, "]");
        }
        return Some(label_start..label_end);
    }
    None
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SubmittedPrompt {
    pub text: String,
    pub attachments: Vec<Attachment>,
}

pub(super) struct PendingPrompt {
    pub id: super::wire::RequestId,
    pub prompt: SubmittedPrompt,
    pub delivery: Option<super::wire::PromptDelivery>,
    pub status: PendingPromptStatus,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum PendingPromptStatus {
    Waiting,
    Cancelling,
    Draft,
    OutcomeUnknown,
}

impl PendingPromptStatus {
    fn is_draft(self) -> bool {
        matches!(self, Self::Draft | Self::OutcomeUnknown)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum ClipboardRoute {
    Elicitation {
        epoch: u64,
        target: super::elicitation::ClipboardTarget,
    },
    Blocked(u64),
    Composer(u64),
    Rename(u64),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ClipboardMode {
    ImageOrText,
    ImageOnly,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SessionPresentation {
    Welcome,
    Conversation,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum SessionSetup {
    Loading,
    Failed,
}

pub enum Action {
    SteerChild {
        id: String,
        generation: u64,
        text: String,
    },
    OpenUserImage(UserImage),
    Usage(Option<String>),
    None,
    Redraw,
    ReadClipboard(ClipboardRoute, ClipboardMode),
    Submit {
        prompt: SubmittedPrompt,
        // Keep the command for retry until Persistent mode is confirmed.
        pursue_draft: Option<String>,
        delivery: Option<super::wire::PromptDelivery>,
    },
    CancelPrompt {
        id: super::wire::RequestId,
    },
    New {
        prompt: Option<String>,
        presentation: SessionPresentation,
    },
    Fork {
        session_id: Option<String>,
        cursor_id: Option<String>,
        prompt: Option<SubmittedPrompt>,
        /// Full `/fork ...` command text so rejections that keep the original
        /// session active restore the fork intent instead of a plain prompt.
        command_draft: Option<String>,
    },
    ListSessions,
    RenameSession {
        session_id: String,
        display_name: Option<String>,
    },
    Resume(String),
    Close,
    SelectModel {
        choice: ModelChoice,
        save_defaults: bool,
    },
    ConfirmModelSwitch(kit_core::protocols::acp::model_switch::Decision),
    SelectExecutionMode {
        id: &'static str,
        enabled: bool,
    },
    SelectEffort {
        effort: String,
        save_defaults: bool,
    },
    Login(AuthMethodTerminal),
    Copy(String),
    Cancel,
    DetachCompose(String),
    CancelBackground(String),
    SearchFiles {
        query: String,
        revision: u64,
        activation: u64,
    },
    Quit,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ComposeView {
    #[default]
    Output,
    Script,
}

pub(super) fn observed_duration(start: Option<Instant>, end: Option<Instant>) -> Option<u64> {
    let duration = end?.checked_duration_since(start?)?;
    Some(u64::try_from(duration.as_millis()).unwrap_or(u64::MAX))
}

/// A model-visible tool call and, for compose, the program running inside it.
pub struct ToolCall {
    /// Opaque ACP identity, independent of the tool name and Runlet source.
    pub parent_id: Option<String>,
    pub child_page: usize,
    pub id: String,
    pub title: String,
    pub kind: ToolKind,
    pub status: ToolCallStatus,
    pub started: Option<Instant>,
    pub finished: Option<Instant>,
    /// The clock stopped, possibly without an observed terminal outcome.
    pub timing_closed: bool,
    /// Runlet source shown inline while this compose call is running.
    pub script: String,
    /// Preview lines retained for inline display (capped at `MAX_TOOL_OUTPUT_ROWS`).
    pub output: Vec<String>,
    /// Total observed tool output lines (capped at `MAX_TOOL_OUTPUT_LINES`) so folded
    /// counts and overflow summaries stay exact without retaining undisplayable lines.
    output_line_count: usize,
    /// Typed tool-result images sharing the user-image retention and decode budgets.
    pub images: Vec<UserImage>,
    /// User-facing summary supplied by an ACP title patch.
    pub intent: Option<String>,
    pub expanded: bool,
    /// The selected view for an expanded completed compose call.
    pub compose_view: ComposeView,
    /// The user explicitly chose the call's expanded state or compose view.
    pub expansion_explicit: bool,
    /// The call detached from its originating turn.
    pub backgrounded: bool,
}

impl ToolCall {
    pub fn is_compose(&self) -> bool {
        self.title == agentkit_tool_compose::COMPOSE_TOOL_NAME
    }

    pub fn display_title(&self) -> &str {
        if !self.is_compose() {
            return &self.title;
        }
        self.intent
            .as_deref()
            .map(str::trim)
            .filter(|intent| !intent.is_empty())
            .unwrap_or("Running tools.")
    }

    pub fn running(&self) -> bool {
        matches!(
            self.status,
            ToolCallStatus::Pending | ToolCallStatus::InProgress
        )
    }

    pub fn output_line_count(&self) -> usize {
        self.output_line_count.max(self.output.len())
    }

    pub fn elapsed(&self) -> Option<u64> {
        self.elapsed_at(Instant::now())
    }

    fn elapsed_at(&self, now: Instant) -> Option<u64> {
        let end = if self.running() && !self.timing_closed {
            Some(now)
        } else {
            self.finished
        };
        observed_duration(self.started, end)
    }

    fn finalize_terminal_state(&mut self, at: Option<Instant>) {
        if self.is_compose() && !self.expansion_explicit {
            self.expanded = false;
            self.compose_view = ComposeView::Output;
        }
        self.finished = at;
        self.timing_closed = true;
    }
}

/// One entry in the transcript.
#[derive(Clone, Debug)]
pub struct UserImage {
    pub(super) key: [u8; 32],
    pub(super) data: String,
    pub(super) mime_type: String,
    pub(super) source_uri: Option<String>,
    /// Source line carrying this image's clickable placeholder label.
    pub(super) line: usize,
    /// Exact plain-label bytes trusted by translation/rewrite, never a parsed URI.
    pub(super) open_label: Option<Range<usize>>,
}

impl UserImage {
    /// Internal hit target only: never sent to an OS URI handler or OSC 8.
    pub(super) fn open_target(&self) -> String {
        format!("kit-image:{}", blake3::Hash::from(self.key).to_hex())
    }

    pub(super) fn new(data: String, mime_type: String, line: usize) -> Option<Self> {
        Self::with_source(data, mime_type, line, None)
    }

    pub(super) fn with_source(
        data: String,
        mime_type: String,
        line: usize,
        source_uri: Option<String>,
    ) -> Option<Self> {
        // Check the encoded and maximum decoded lengths before hashing or retaining
        // attacker-controlled ACP payloads. The exact decode stays lazy.
        if data.len() > MAX_IMAGE_BASE64_BYTES {
            return None;
        }
        let padding = data
            .as_bytes()
            .iter()
            .rev()
            .take_while(|&&byte| byte == b'=')
            .take(2)
            .count();
        let decoded_upper_bound = data
            .len()
            .div_ceil(4)
            .saturating_mul(3)
            .saturating_sub(padding);
        if decoded_upper_bound > MAX_IMAGE_SOURCE_BYTES {
            return None;
        }
        let mut hasher = blake3::Hasher::new();
        hasher.update(mime_type.as_bytes());
        hasher.update(&[0]);
        hasher.update(data.as_bytes());
        Some(Self {
            key: *hasher.finalize().as_bytes(),
            data,
            mime_type,
            source_uri,
            line,
            open_label: None,
        })
    }
}

#[derive(Clone, Debug)]
pub struct UserMessage {
    pub(super) text: String,
    pub(super) images: Vec<UserImage>,
}

impl From<String> for UserMessage {
    fn from(text: String) -> Self {
        Self {
            text,
            images: Vec::new(),
        }
    }
}

#[derive(Clone, Debug)]
pub enum AgentPart {
    Text(String),
    Image(UserImage),
}

pub enum Block {
    User(UserMessage),
    Agent(String),
    AgentParts(Vec<AgentPart>),
    Thought {
        text: String,
        started: Option<Instant>,
        millis: Option<u64>,
        closed: bool,
    },
    Tool(Box<ToolCall>),
    /// A turn ended. `background` counts detached programs still running
    /// then; `since_prompt` is wall time since the user's last new prompt,
    /// spanning the autonomous turns that follow a background result.
    TurnDuration {
        background: usize,
        since_prompt: Option<u64>,
    },
    /// A detached program finished after its turn had already ended.
    BackgroundResult {
        title: String,
        millis: Option<u64>,
        failed: bool,
    },
    /// Transcript history was compacted into a note.
    Compacted {
        reason: String,
        millis: u64,
    },
    Notice(String),
    Error(String),
}

pub(super) struct CachedTranscriptImage {
    pub block: Option<usize>,
    pub source: usize,
    pub row: usize,
    pub destination: Option<String>,
}

pub(super) type TranscriptTag = (Option<std::sync::Arc<str>>, Option<CodeHit>, Option<usize>);
pub(super) type TaggedTranscriptLine = (super::wrap::LinkedLine, TranscriptTag);
/// Bounds retained unwrapped lines and aggregate heap allocations across all
/// blocks in an `App` so long multi-week sessions keep resize acceleration
/// within a small fixed footprint.
pub(super) const MAX_REWRAP_CACHED_LINES: usize = 8_192;
pub(super) const MAX_REWRAP_CACHED_BYTES: usize = 512 * 1024;
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct EvictionPinnedFloor {
    pub cached_rows: usize,
    pub vis_start: usize,
    pub vis_end: usize,
    pub selection: Option<(usize, usize)>,
}

/// Bounds rendered transcript rows kept materialized across an `App` so
/// multi-week sessions retain bounded memory without losing scrollback.
pub(super) const MAX_CACHED_TRANSCRIPT_ROWS: usize = 4_096;
pub(super) const CACHED_TRANSCRIPT_ROWS_TARGET: usize = 3_072;

pub(super) struct CachedTranscriptBlock {
    pub revision: u64,
    pub rows: Vec<CachedTranscriptRow>,
    /// Last measured row count for this block; preserved when `evicted` is true
    /// so `transcript_prefixes` and scroll geometry stay exact.
    pub row_count: usize,
    pub evicted: bool,
    pub images: Vec<CachedTranscriptImage>,
    /// Byte length of the frozen prefix inside the block's text; replacements
    /// clear `prefix_valid` so append-only streaming needs no duplicate copy
    /// while preserving `rows.len()` for reflow interaction clearing.
    pub stable_prefix_len: usize,
    pub prefix_valid: bool,
    pub prefix_rows: usize,
    pub prefix_lines: usize,
    pub prefix_syntax_budget: usize,
    pub prefix_open_fence: Option<super::markdown::OpenFenceState>,
    pub open_fence_start_row: Option<usize>,
    pub open_fence_start_line: Option<usize>,
    /// Live end byte offset for an unclosed fence's frozen rows, resolved on
    /// viewport materialization in O(1) per append and finalized once on close.
    pub open_fence_end: Option<usize>,
    pub rendered_width: usize,
    pub images_enabled: bool,
    /// Widest unwrapped logical line in this block (`usize::MAX` for blocks
    /// whose layout depends directly on terminal width beyond line wrapping).
    pub max_line_width: usize,
    pub prefix_max_line_width: usize,
    pub has_table: bool,
    pub has_open_fence: bool,
    pub rewrap_lines: Option<Vec<TaggedTranscriptLine>>,
    pub rewrap_bytes: usize,
}

impl CachedTranscriptBlock {
    pub(super) fn resolved_code_hit(&self, row_index: usize) -> Option<CodeHit> {
        let mut hit = self.rows.get(row_index)?.1.1.clone()?;
        if let (Some(start), Some(end)) = (self.open_fence_start_row, self.open_fence_end)
            && row_index >= start
            && row_index < self.prefix_rows
        {
            hit.range.end = end;
        }
        Some(hit)
    }

    /// Drops rendered rows, inline image placements, and rewrap buffers while
    /// keeping `row_count` and width/table invariants so scroll geometry stays
    /// exact until the block scrolls back into view.
    pub(super) fn evict(&mut self) -> (usize, usize, usize) {
        if self.evicted {
            return (0, 0, 0);
        }
        let freed_rows = self.rows.len();
        let freed_rewrap_lines = self.rewrap_lines.as_ref().map_or(0, Vec::len);
        let freed_rewrap_bytes = self.rewrap_bytes;
        self.rows = Vec::new();
        self.images = Vec::new();
        self.rewrap_lines = None;
        self.rewrap_bytes = 0;
        self.stable_prefix_len = 0;
        self.prefix_valid = false;
        self.prefix_rows = 0;
        self.prefix_lines = 0;
        self.prefix_open_fence = None;
        self.open_fence_start_row = None;
        self.open_fence_start_line = None;
        self.open_fence_end = None;
        self.evicted = true;
        (freed_rows, freed_rewrap_lines, freed_rewrap_bytes)
    }
}

/// What the client is doing right now.
#[derive(PartialEq, Eq)]
pub enum Phase {
    Idle,
    Working,
    Blocked,
    Cancelling,
}

#[derive(Clone, Copy)]
enum MessageRole {
    User,
    Agent,
    Thought,
}

#[derive(Clone, Debug, PartialEq)]
pub struct AgentRow {
    pub focus_can_steer: bool,
    pub id: String,
    pub name: String,
    pub status: SubagentStatus,
    pub outcome: Option<GenerationOutcome>,
    pub generation: u64,
    pub task: String,
    pub parent_id: Option<String>,
    pub parent_name: Option<String>,
    pub harness: String,
    pub vendor: HarnessVendor,
    pub model: Option<String>,
    pub created_at_unix_ms: u64,
    pub generation_started_at_unix_ms: u64,
    pub generation_finished_at_unix_ms: Option<u64>,
    pub usage: Option<ContextUsage>,
    pub cost: Option<agent_client_protocol::v2::schema::Cost>,
    pub activity: AgentActivity,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AgentActivity {
    tools: Vec<(String, String, bool)>,
    plan: Option<String>,
    title: Option<String>,
}

impl AgentActivity {
    fn apply(&mut self, activity: kit_core::events::SubagentActivity) {
        use kit_core::events::SubagentActivity;
        match activity {
            SubagentActivity::Tool { id, title, running } => {
                let index = self
                    .tools
                    .iter()
                    .position(|tool| tool.0 == id)
                    .unwrap_or_else(|| {
                        self.tools.push((id, String::new(), true));
                        self.tools.len() - 1
                    });
                let tool = &mut self.tools[index];
                if let Some(title) = title {
                    tool.1 = title;
                }
                if let Some(running) = running {
                    tool.2 = running;
                }
            }
            SubagentActivity::Retry { .. } => {}
            SubagentActivity::Plan { entry } => self.plan = entry,
            SubagentActivity::Title { title } => self.title = title,
        }
    }

    fn clear_transient(&mut self) {
        self.tools.clear();
        self.plan = None;
    }
}

impl AgentRow {
    pub fn excerpt(&self) -> &str {
        self.activity
            .tools
            .iter()
            .rev()
            .find(|tool| tool.2 && !tool.1.trim().is_empty())
            .map(|tool| tool.1.as_str())
            .or(self
                .activity
                .plan
                .as_deref()
                .filter(|text| !text.trim().is_empty()))
            .or(self
                .activity
                .title
                .as_deref()
                .filter(|text| !text.trim().is_empty()))
            .unwrap_or(&self.task)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct AgentTreeRow<'a> {
    pub row: &'a AgentRow,
    pub depth: usize,
    pub ancestor_has_next_sibling: Vec<bool>,
    pub has_next_sibling: bool,
    pub missing_parent: bool,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AgentCounts {
    pub total: usize,
    pub starting: usize,
    pub working: usize,
    pub idle: usize,
}

pub struct App {
    pub(super) gateway_epoch: u64,
    pub(super) gateway_blocked: bool,
    pub(super) gateway_status: Option<String>,
    gateway_candidate: Option<recovery::Candidate>,
    pub child_focus: Option<String>,
    session_messages: HashMap<String, super::wire::SessionMessage>,
    child_sessions: HashMap<String, subagent_sessions::Association>,
    pub child_views: HashMap<String, ChildView>,
    pub agents_selected: Option<String>,
    pub agents_keyboard_focus: bool,
    pub child_back_area: Rect,
    pub root: PathBuf,
    pub provider: String,
    pub model: String,
    pub model_choices: Vec<ModelChoice>,
    /// Providers with resolved credentials, from the catalog's model groups;
    /// `None` until the agent advertises a catalog.
    catalog_providers: Option<Vec<String>>,
    provider_login: Option<ProviderLogin>,
    pub model_dialog: Option<ModelDialog>,
    pub(super) elicitations: VecDeque<super::elicitation_requests::Pending>,
    pub model_switch: Option<ModelSwitch>,
    next_model_switch: u64,
    pub reasoning_effort: String,
    pub select_modes: std::collections::BTreeSet<&'static str>,
    pub execution_modes: std::collections::BTreeMap<&'static str, bool>,
    pub effort_choices: Vec<EffortChoice>,
    pub effort_dialog: Option<EffortDialog>,
    pub session_choices: Vec<kit_core::session::CatalogEntry>,
    // No live patch yet, or an explicit title (including a clear).
    live_session_title: Option<Option<String>>,
    pub(crate) session_choice_rows: Vec<SessionLineageRow>,
    pub session_dialog: Option<SessionDialog>,
    pub fork_point_dialog: Option<ForkPointDialog>,
    pub pending_fork_checkout: Option<PendingForkCheckout>,
    session_cursors: Vec<SessionCursor>,
    session_cursor_indices: HashMap<String, usize>,
    pub file_picker: Option<FilePickerDialog>,
    session_catalog_pending: bool,
    pub auth_methods: Vec<AuthMethodTerminal>,
    pub available_commands: Vec<SlashCommand>,
    pub command_completion_selected: usize,
    command_completion_query: Option<String>,
    command_completion_dismissed: Option<String>,
    pub a2a: String,
    pub session_id: Option<String>,
    pub blocks: Vec<Block>,
    pub session_presentation: SessionPresentation,
    pub(super) session_setup: Option<SessionSetup>,
    tool_indices: HashMap<String, usize>,
    /// Reverse ACP edges also retain children waiting for an unseen parent.
    tool_dependents: HashMap<String, BTreeSet<usize>>,
    pub(super) tool_owners: HashMap<usize, usize>,
    pub(super) grouped_tools: HashMap<usize, Vec<usize>>,
    pub(super) transcript_cache: Vec<Option<CachedTranscriptBlock>>,
    pub(super) transcript_revisions: Vec<u64>,
    pub(super) transcript_dirty: BTreeSet<usize>,
    pub(super) transcript_dynamic: BTreeSet<usize>,
    pub(super) transcript_thoughts: BTreeSet<usize>,
    pub(super) transcript_prefixes: Vec<usize>,
    pub(super) transcript_cache_width: usize,
    pub(super) cached_transcript_rows: usize,
    pub(super) resident_transcript_blocks: BTreeSet<usize>,
    pub(super) eviction_pinned_floor: Option<EvictionPinnedFloor>,
    pub(super) rewrap_cached_lines: usize,
    pub(super) rewrap_cached_bytes: usize,
    retained_image_source_bytes: usize,
    image_source_limit_noticed: bool,
    attachment_cache: SessionAttachmentCache,
    next_transcript_revision: u64,
    transcript_focus_index: Option<usize>,
    pub editor: Editor,
    pub attachments: Vec<Attachment>,
    retained_attachment_files: RetainedAttachmentFiles,
    next_attachment: usize,
    submitted_attachment: usize,
    clipboard_route_epoch: u64,
    pub(super) pending_clipboard: Vec<String>,
    pub phase: Phase,
    pub turn_started: Option<Instant>,
    turn_failure: Option<String>,
    /// When the most recent user message entered the conversation.
    prompt_started: Option<Instant>,
    prompt_seen: bool,
    /// Scoped event clock: outer None is live, inner None is unknown replay timing.
    observation_time: Option<Option<Instant>>,
    pub can_steer: bool,
    pub can_queue: bool,
    pub can_fork: bool,
    pub session_picker_fork_on_enter: bool,
    pub(super) selected_prompt: Option<super::wire::RequestId>,
    pub(super) queue_focused: bool,
    /// Asynchronous selector closure must not redirect stale destructive keys.
    pub(super) queue_handoff: bool,
    pub(super) pending_prompts: VecDeque<PendingPrompt>,
    message_blocks: HashMap<String, usize>,
    /// The previous assistant stream ended; the next text starts a new block.
    agent_stream_sealed: bool,
    /// Exact source bytes in the latest assistant stream, before TUI rendering.
    latest_agent_source: String,
    pub compacting: bool,
    pub usage: Option<ContextUsage>,
    pub cost: Option<agent_client_protocol::v2::schema::Cost>,
    pub logs: Vec<String>,
    pub show_logs: bool,
    /// Shared child storage outlives individual sessions.
    pub storage_pending: bool,
    pub storage_exhausted: bool,
    pub show_thoughts: bool,
    agents_visible: bool,
    agents_auto_opened: bool,
    agents: HashMap<String, AgentRow>,
    /// Latest cumulative report per child session, retained after roster removal.
    agent_costs: HashMap<String, agent_client_protocol::v2::schema::Cost>,
    agent_versions: HashMap<String, (u64, u8)>,
    /// Process-lifetime terminal suppression for IDs removed by subtree cleanup.
    cleaned_agent_ids: HashSet<String>,
    cleaned_agent_ancestors: HashSet<String>,
    agents_scroll: usize,
    agents_viewport: usize,
    agents_area: Rect,
    /// Header cell range of the session id, a click target for the resume command.
    pub(super) session_area: Rect,
    /// Tool card selected for output toggling or background cancellation.
    pub focused_call_id: Option<String>,
    pub tick: usize,
    pub scroll: usize,
    pub follow: bool,
    /// Rendered transcript height and total line count from the last frame.
    pub viewport: usize,
    pub total_lines: usize,
    /// Prompt field width from the last frame, for row-wise cursor movement.
    pub prompt_width: usize,
    /// Which tool call owns each visible transcript row, and where that area
    /// started, so a click can be mapped back to a card.
    pub row_calls: Vec<Option<std::sync::Arc<str>>>,
    pub row_links: Vec<super::wrap::RowLinks>,
    /// Exact fenced-code content owned by each visible transcript row.
    pub row_code: Vec<Option<CodeHit>>,
    pub transcript_top: usize,
    pub transcript_left: usize,
    pub transcript_width: usize,
    /// Transcript scrollbar cells from the last frame; empty when no bar shows.
    pub transcript_bar: Rect,
    /// While a left press that began on the scrollbar is held, the grabbed
    /// cell's distance from the thumb's top, so the thumb tracks the pointer,
    /// and the pointer's last row, so only real movement scrolls.
    scrollbar_grab: Option<(usize, u16)>,
    pub selection: Option<Selection>,
    /// Observed Command+C forwarding; protocol support alone cannot prove it.
    pub command_copy_observed: bool,
    /// Pending left press; the flag suppresses a release-click when this press
    /// dismissed an older selection, while still allowing it to start a drag.
    press: Option<(usize, usize, bool)>,
    pub toast: Option<(String, Instant)>,
    notices: VecDeque<(String, Instant)>,
    /// When the last key arrived, for telling a paste from typing.
    pub last_key: Option<Instant>,
    next_file_search_revision: u64,
}

/// A key arriving this soon after the previous one is machine-fast: pasted
/// text in a terminal that cannot bracket a paste, not someone typing. A
/// return in such a burst is a line break in the pasted text, not a send.
const PASTE_GAP: Duration = Duration::from_millis(8);

fn edit_distance_slice_within<T: Eq>(a: &[T], b: &[T], limit: usize) -> Option<usize> {
    if a.len().abs_diff(b.len()) > limit {
        return None;
    }
    let prefix = a.iter().zip(b).take_while(|(x, y)| x == y).count();
    let a = &a[prefix..];
    let b = &b[prefix..];
    let suffix = a
        .iter()
        .rev()
        .zip(b.iter().rev())
        .take_while(|(x, y)| x == y)
        .count();
    let a = &a[..a.len() - suffix];
    let b = &b[..b.len() - suffix];
    if a.is_empty() {
        return (b.len() <= limit).then_some(b.len());
    }
    if b.is_empty() {
        return (a.len() <= limit).then_some(a.len());
    }
    let run = |costs: &mut [usize]| -> Option<usize> {
        for (column, cell) in costs.iter_mut().enumerate() {
            *cell = column;
        }
        for (row, a_ch) in a.iter().enumerate() {
            let mut previous = costs[0];
            costs[0] = row + 1;
            let mut row_min = costs[0];
            for (column, b_ch) in b.iter().enumerate() {
                let old = costs[column + 1];
                let value = if a_ch == b_ch {
                    previous
                } else {
                    1 + previous.min(costs[column]).min(old)
                };
                previous = old;
                costs[column + 1] = value;
                row_min = row_min.min(value);
            }
            if row_min > limit {
                return None;
            }
        }
        let distance = costs[b.len()];
        (distance <= limit).then_some(distance)
    };
    if b.len() < 64 {
        let mut stack = [0usize; 64];
        run(&mut stack[..=b.len()])
    } else {
        let mut heap = vec![0usize; b.len() + 1];
        run(&mut heap)
    }
}

fn edit_distance_within(
    left: &str,
    left_chars: usize,
    right: &str,
    right_chars: usize,
    limit: usize,
) -> Option<usize> {
    if left_chars.abs_diff(right_chars) > limit {
        return None;
    }
    if left.is_ascii() && right.is_ascii() {
        return edit_distance_slice_within(left.as_bytes(), right.as_bytes(), limit);
    }
    let left_chars = left.chars().collect::<Vec<_>>();
    let right_chars = right.chars().collect::<Vec<_>>();
    edit_distance_slice_within(&left_chars, &right_chars, limit)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct ModelScore {
    tier: u8,
    distance: usize,
    unmatched: usize,
    gaps: usize,
    start: usize,
}

fn split_model_tokens(value: &str) -> impl Iterator<Item = &str> {
    value
        .split(|character: char| !character.is_alphanumeric())
        .filter(|part| !part.is_empty())
}

fn lowercase_cow(value: &str) -> std::borrow::Cow<'_, str> {
    if value.is_ascii() && !value.bytes().any(|byte| byte.is_ascii_uppercase()) {
        std::borrow::Cow::Borrowed(value)
    } else {
        std::borrow::Cow::Owned(value.to_lowercase())
    }
}

fn typo_limit_for_len(char_len: usize) -> usize {
    match char_len {
        0..=3 => 0,
        4..=7 => 1,
        _ => 2,
    }
}

#[derive(Default)]
struct ModelScoreScratch {
    previous: Vec<Option<(usize, usize)>>,
    next: Vec<Option<(usize, usize)>>,
}

struct PreparedModelQuery {
    normalized: String,
    tokens: Vec<(String, usize, usize)>,
}

impl PreparedModelQuery {
    fn new(query: &str) -> Option<Self> {
        let normalized = query.trim().to_lowercase();
        let tokens = split_model_tokens(&normalized)
            .map(|token| {
                let char_len = token.chars().count();
                (token.to_owned(), char_len, typo_limit_for_len(char_len))
            })
            .collect::<Vec<_>>();
        (!tokens.is_empty()).then_some(Self { normalized, tokens })
    }

    fn score(
        &self,
        name: &str,
        qualifier: &str,
        scratch: &mut ModelScoreScratch,
    ) -> Option<ModelScore> {
        let model = lowercase_cow(name);
        let basename = model.rsplit('/').next().unwrap_or(model.as_ref());

        if self.normalized == model.as_ref() || self.normalized == basename {
            return Some(ModelScore {
                tier: 0,
                distance: 0,
                unmatched: 0,
                gaps: 0,
                start: 0,
            });
        }

        if basename.len() != model.len()
            && split_model_tokens(basename)
                .eq(self.tokens.iter().map(|(token, _, _)| token.as_str()))
        {
            return Some(ModelScore {
                tier: 1,
                distance: 0,
                unmatched: 0,
                gaps: 0,
                start: 0,
            });
        }

        let candidate_tokens = split_model_tokens(model.as_ref())
            .map(|token| {
                let char_len = if token.is_ascii() {
                    token.len()
                } else {
                    token.chars().count()
                };
                (token, char_len)
            })
            .collect::<Vec<_>>();
        if candidate_tokens.len() == self.tokens.len()
            && candidate_tokens
                .iter()
                .zip(&self.tokens)
                .all(|((cand, _), (term, _, _))| *cand == term.as_str())
        {
            return Some(ModelScore {
                tier: 1,
                distance: 0,
                unmatched: 0,
                gaps: 0,
                start: 0,
            });
        }
        if let Some(start) = candidate_tokens
            .windows(self.tokens.len())
            .position(|tokens| {
                tokens
                    .iter()
                    .zip(&self.tokens)
                    .all(|((cand, _), (term, _, _))| *cand == term.as_str())
            })
        {
            return Some(ModelScore {
                tier: 2,
                distance: 0,
                unmatched: candidate_tokens.len() - self.tokens.len(),
                gaps: 0,
                start,
            });
        }
        if let Some(score) = ordered_token_score(&candidate_tokens, &self.tokens, scratch) {
            return Some(score);
        }

        if qualifier.is_empty() {
            return None;
        }
        let qualifier_lower = lowercase_cow(qualifier);
        let mut all_tokens = split_model_tokens(qualifier_lower.as_ref())
            .map(|token| {
                let char_len = if token.is_ascii() {
                    token.len()
                } else {
                    token.chars().count()
                };
                (token, char_len)
            })
            .collect::<Vec<_>>();
        if all_tokens.is_empty() {
            return None;
        }
        all_tokens.extend(candidate_tokens);
        ordered_token_score(&all_tokens, &self.tokens, scratch)
            .map(|score| ModelScore { tier: 4, ..score })
    }
}

fn ordered_token_score(
    candidate: &[(&str, usize)],
    query: &[(String, usize, usize)],
    scratch: &mut ModelScoreScratch,
) -> Option<ModelScore> {
    if candidate.len() < query.len() {
        return None;
    }
    scratch.previous.clear();
    scratch.previous.resize(candidate.len(), None);
    scratch.next.clear();
    scratch.next.resize(candidate.len(), None);
    for (term_index, (term, term_chars, limit)) in query.iter().enumerate() {
        scratch.next.fill(None);
        let mut any_hit = false;
        for (index, &(token, token_chars)) in candidate.iter().enumerate() {
            if index < term_index {
                continue;
            }
            let edit = if token.starts_with(term.as_str()) {
                token_chars - *term_chars
            } else if *limit == 0 {
                continue;
            } else {
                let Some(edit) =
                    edit_distance_within(token, token_chars, term, *term_chars, *limit)
                else {
                    continue;
                };
                edit
            };
            scratch.next[index] = if term_index == 0 {
                Some((edit, index))
            } else {
                scratch.previous[..index]
                    .iter()
                    .flatten()
                    .map(|(distance, start)| (distance + edit, *start))
                    .min_by_key(|(distance, start)| (*distance, Reverse(*start)))
            };
            if scratch.next[index].is_some() {
                any_hit = true;
            }
        }
        if !any_hit {
            return None;
        }
        std::mem::swap(&mut scratch.previous, &mut scratch.next);
    }

    scratch
        .previous
        .iter()
        .enumerate()
        .filter_map(|(end, state)| {
            state.map(|(distance, start)| ModelScore {
                tier: 3,
                distance,
                unmatched: candidate.len().saturating_sub(query.len()),
                gaps: (end - start + 1).saturating_sub(query.len()),
                start,
            })
        })
        .min()
}

fn rank_by_name<T>(items: Vec<T>, query: &str, name: impl Fn(&T) -> &str) -> Vec<T> {
    if query.trim().is_empty() {
        return items;
    }
    let Some(prepared) = PreparedModelQuery::new(query) else {
        return Vec::new();
    };
    let mut scratch = ModelScoreScratch::default();
    let mut ranked = items
        .into_iter()
        .enumerate()
        .filter_map(|(index, item)| {
            prepared
                .score(name(&item), "", &mut scratch)
                .map(|score| (score, index, item))
        })
        .collect::<Vec<_>>();
    ranked.sort_by_key(|(score, index, _)| (*score, *index));
    ranked.into_iter().map(|(_, _, item)| item).collect()
}

fn agent_status_rank(status: SubagentStatus) -> u8 {
    match status {
        SubagentStatus::Starting => 0,
        SubagentStatus::Working => 1,
        SubagentStatus::Idle => 2,
        SubagentStatus::Removed => 3,
    }
}

impl App {
    pub fn new(root: PathBuf, provider: String, model: String, a2a: String) -> Self {
        Self {
            gateway_epoch: 0,
            gateway_blocked: false,
            gateway_status: None,
            gateway_candidate: None,
            child_focus: None,
            session_messages: HashMap::new(),
            child_sessions: HashMap::new(),
            child_views: HashMap::new(),
            agents_selected: None,
            agents_keyboard_focus: false,
            child_back_area: Rect::default(),
            root,
            provider,
            model,
            model_choices: Vec::new(),
            catalog_providers: None,
            provider_login: None,
            model_dialog: None,
            elicitations: VecDeque::new(),
            model_switch: None,
            next_model_switch: 0,
            reasoning_effort: "default".into(),
            select_modes: Default::default(),
            execution_modes: Default::default(),
            effort_choices: Vec::new(),
            effort_dialog: None,
            session_choices: Vec::new(),
            live_session_title: None,
            session_choice_rows: Vec::new(),
            session_dialog: None,
            fork_point_dialog: None,
            pending_fork_checkout: None,
            session_cursors: Vec::new(),
            session_cursor_indices: HashMap::new(),
            file_picker: None,
            session_catalog_pending: false,
            auth_methods: Vec::new(),
            available_commands: Vec::new(),
            command_completion_selected: 0,
            command_completion_query: None,
            command_completion_dismissed: None,
            a2a,
            session_id: None,
            blocks: Vec::new(),
            session_presentation: SessionPresentation::Welcome,
            session_setup: None,
            tool_indices: HashMap::new(),
            tool_dependents: HashMap::new(),
            tool_owners: HashMap::new(),
            grouped_tools: HashMap::new(),
            transcript_cache: Vec::new(),
            transcript_revisions: Vec::new(),
            transcript_dirty: BTreeSet::new(),
            transcript_dynamic: BTreeSet::new(),
            transcript_thoughts: BTreeSet::new(),
            transcript_prefixes: vec![0],
            transcript_cache_width: 0,
            cached_transcript_rows: 0,
            resident_transcript_blocks: BTreeSet::new(),
            eviction_pinned_floor: None,
            rewrap_cached_lines: 0,
            rewrap_cached_bytes: 0,
            retained_image_source_bytes: 0,
            image_source_limit_noticed: false,
            attachment_cache: SessionAttachmentCache::default(),
            next_transcript_revision: 0,
            transcript_focus_index: None,
            editor: Editor::default(),
            attachments: Vec::new(),
            retained_attachment_files: RetainedAttachmentFiles::default(),
            next_attachment: 0,
            submitted_attachment: 0,
            clipboard_route_epoch: 0,
            pending_clipboard: Vec::new(),
            phase: Phase::Idle,
            turn_started: None,
            turn_failure: None,
            prompt_started: None,
            prompt_seen: false,
            observation_time: None,
            can_steer: false,
            can_queue: false,
            can_fork: false,
            session_picker_fork_on_enter: false,
            selected_prompt: None,
            queue_focused: false,
            queue_handoff: false,
            pending_prompts: VecDeque::new(),
            message_blocks: HashMap::new(),
            agent_stream_sealed: false,
            latest_agent_source: String::new(),
            compacting: false,
            usage: None,
            cost: None,
            logs: Vec::new(),
            show_logs: false,
            storage_pending: false,
            storage_exhausted: false,
            show_thoughts: false,
            agents_visible: false,
            agents_auto_opened: false,
            agents: HashMap::new(),
            agent_costs: HashMap::new(),
            agent_versions: HashMap::new(),
            cleaned_agent_ids: HashSet::new(),
            cleaned_agent_ancestors: HashSet::new(),
            agents_scroll: 0,
            agents_viewport: 0,
            agents_area: Rect::default(),
            session_area: Rect::default(),
            focused_call_id: None,
            tick: 0,
            scroll: 0,
            follow: true,
            viewport: 0,
            total_lines: 0,
            prompt_width: 80,
            row_calls: Vec::new(),
            row_links: Vec::new(),
            row_code: Vec::new(),
            transcript_top: 0,
            transcript_left: 0,
            transcript_width: 0,
            selection: None,
            command_copy_observed: false,
            press: None,
            transcript_bar: Rect::default(),
            scrollbar_grab: None,
            toast: None,
            notices: VecDeque::new(),
            last_key: None,
            next_file_search_revision: 0,
        }
    }

    pub fn working(&self) -> bool {
        self.phase != Phase::Idle
    }

    pub(super) fn has_unsettled_prompts(&self) -> bool {
        self.pending_prompts
            .iter()
            .any(|pending| !pending.status.is_draft())
    }

    fn command_completion_prefix(&self) -> Option<&str> {
        if self.queue_focused || self.pending_fork_checkout.is_some() {
            return None;
        }
        command::completion_prefix(self.editor.text(), self.editor.cursor())
    }

    pub fn command_completions(&self) -> Vec<SlashCommand> {
        let Some(prefix) = self.command_completion_prefix() else {
            return Vec::new();
        };
        if self.command_completion_dismissed.as_deref() == Some(prefix) {
            return Vec::new();
        }
        command::completions(
            self.editor.text(),
            self.editor.cursor(),
            &self.available_commands,
            !self.auth_methods.is_empty(),
        )
    }

    fn sync_command_completion(&mut self) {
        let query = self.command_completion_prefix().map(str::to_string);
        if query != self.command_completion_query {
            self.command_completion_selected = 0;
            self.command_completion_dismissed = None;
            self.command_completion_query = query;
        }
        let count = command::completions(
            self.editor.text(),
            self.editor.cursor(),
            &self.available_commands,
            !self.auth_methods.is_empty(),
        )
        .len();
        self.command_completion_selected = self
            .command_completion_selected
            .min(count.saturating_sub(1));
    }

    fn collapse_last_tool_output(&mut self) {
        let previous = self.blocks.len().checked_sub(1).filter(|&index| {
            matches!(
                &self.blocks[index],
                Block::Tool(call) if call.expanded && !call.expansion_explicit
            )
        });
        if let Some(index) = previous {
            if let Block::Tool(call) = &mut self.blocks[index] {
                call.expanded = false;
            }
            self.mark_block_dirty(index);
        }
    }

    fn push_block(&mut self, block: Block) {
        if !matches!(block, Block::TurnDuration { .. }) {
            self.collapse_last_tool_output();
        }
        let index = self.blocks.len();
        let thought = matches!(block, Block::Thought { .. });
        let dynamic = Self::block_is_dynamic(&block);
        let tool_id = match &block {
            Block::Tool(call) => Some(call.id.clone()),
            _ => None,
        };
        self.blocks.push(block);
        self.next_transcript_revision = self.next_transcript_revision.wrapping_add(1);
        self.transcript_revisions
            .push(self.next_transcript_revision);
        self.transcript_cache.push(None);
        self.transcript_prefixes
            .push(self.transcript_prefixes.last().copied().unwrap_or(0));
        self.transcript_dirty.insert(index);
        if thought {
            self.transcript_thoughts.insert(index);
        }
        if dynamic {
            self.transcript_dynamic.insert(index);
        }
        if let Some(id) = &tool_id {
            self.tool_indices.insert(id.clone(), index);
            self.refresh_tool_groups(index);
        }
        if tool_id.as_deref() == self.focused_call_id.as_deref()
            || tool_id.is_some() && self.focused_call_id.is_none()
        {
            self.set_focus_index(Some(index));
        }
    }

    fn block_is_dynamic(block: &Block) -> bool {
        match block {
            Block::Thought { closed, .. } => !closed,
            Block::Tool(call) => call.running() && !call.timing_closed,
            _ => false,
        }
    }

    fn reclassify_dynamic(&mut self, index: usize) {
        if self.blocks.get(index).is_some_and(Self::block_is_dynamic) {
            self.transcript_dynamic.insert(index);
        } else {
            self.transcript_dynamic.remove(&index);
        }
    }

    fn mark_block_dirty(&mut self, index: usize) {
        // Hit ranges describe the last presented frame, not the newly mutated
        // source. Only inspect the bounded viewport; preserve selection state.
        for hit in &mut self.row_code {
            if hit.as_ref().is_some_and(|hit| hit.block == index) {
                *hit = None;
            }
        }
        if let Some(&owner) = self.tool_owners.get(&index) {
            self.mark_block_dirty(owner);
        }
        if let Some(revision) = self.transcript_revisions.get_mut(index) {
            self.next_transcript_revision = self.next_transcript_revision.wrapping_add(1);
            *revision = self.next_transcript_revision;
            self.transcript_dirty.insert(index);
        }
    }

    /// Aligns cache bookkeeping for tests and other direct transcript setup.
    pub(super) fn sync_transcript_cache(&mut self) {
        if self.transcript_cache.len() > self.blocks.len() {
            self.resident_transcript_blocks
                .retain(|&index| index < self.blocks.len());
            for cached in self.transcript_cache.drain(self.blocks.len()..).flatten() {
                self.cached_transcript_rows = self
                    .cached_transcript_rows
                    .saturating_sub(cached.rows.len());
                if let Some(lines) = cached.rewrap_lines {
                    self.rewrap_cached_lines = self.rewrap_cached_lines.saturating_sub(lines.len());
                    self.rewrap_cached_bytes =
                        self.rewrap_cached_bytes.saturating_sub(cached.rewrap_bytes);
                }
            }
        }
        self.transcript_revisions.truncate(self.blocks.len());
        self.transcript_dirty
            .retain(|index| *index < self.blocks.len());
        self.transcript_dynamic
            .retain(|index| *index < self.blocks.len());
        self.transcript_thoughts
            .retain(|index| *index < self.blocks.len());
        while self.transcript_revisions.len() < self.blocks.len() {
            let index = self.transcript_revisions.len();
            self.next_transcript_revision = self.next_transcript_revision.wrapping_add(1);
            self.transcript_revisions
                .push(self.next_transcript_revision);
            self.transcript_cache.push(None);
            self.transcript_dirty.insert(index);
            if matches!(self.blocks[index], Block::Thought { .. }) {
                self.transcript_thoughts.insert(index);
            }
            if Self::block_is_dynamic(&self.blocks[index]) {
                self.transcript_dynamic.insert(index);
            }
            if let Block::Tool(call) = &self.blocks[index] {
                self.tool_indices.insert(call.id.clone(), index);
            }
            if matches!(self.blocks[index], Block::Tool(_))
                && (self.focused_call_id.is_none()
                    || matches!(
                        &self.blocks[index],
                        Block::Tool(call) if Some(call.id.as_str()) == self.focused_call_id.as_deref()
                    ))
            {
                self.set_focus_index(Some(index));
            }
        }
        if let Some(id) = &self.focused_call_id
            && !self.transcript_focus_index.is_some_and(
                |index| matches!(&self.blocks[index], Block::Tool(call) if &call.id == id),
            )
        {
            let focus = self
                .blocks
                .iter()
                .rposition(|block| matches!(block, Block::Tool(call) if &call.id == id));
            self.set_focus_index(focus);
        }
        self.transcript_prefixes
            .resize(self.blocks.len().saturating_add(1), 0);
    }

    fn set_focus_index(&mut self, index: Option<usize>) {
        let old = self.transcript_focus_index;
        if old == index {
            return;
        }
        self.transcript_focus_index = index;
        if let Some(old) = old {
            self.mark_block_dirty(old);
        }
        if let Some(index) = index {
            self.mark_block_dirty(index);
        }
    }

    fn prepare_focused_call(&mut self, id: String) {
        self.focused_call_id = Some(id);
        self.set_focus_index(None);
    }

    fn focus_call_by_id(&mut self, id: String) {
        let index = self.call_index(&id);
        self.focused_call_id = Some(id);
        self.set_focus_index(index);
    }

    pub(super) fn transcript_call_is_focused(&self, index: usize) -> bool {
        self.transcript_focus_index == Some(index)
    }

    fn toggle_thoughts(&mut self) {
        self.show_thoughts = !self.show_thoughts;
        let thoughts: Vec<_> = self.transcript_thoughts.iter().copied().collect();
        for index in thoughts {
            self.mark_block_dirty(index);
        }
    }

    /// Whether periodic polling must run maintenance or advance animations.
    /// This does not mean that every poll needs a terminal frame.
    pub fn needs_redraw_tick(&self) -> bool {
        !self.elicitations.is_empty()
            || self.toast.is_some()
            || !self.notices.is_empty()
            || self
                .child_focus
                .as_ref()
                .and_then(|id| self.child_views.get(id))
                .is_some_and(|view| !view.app.notices.is_empty())
            || self.has_tick_animation()
    }

    fn has_tick_animation(&self) -> bool {
        self.working()
            || !self.transcript_dynamic.is_empty()
            || self.agents.values().any(|row| match row.status {
                SubagentStatus::Starting | SubagentStatus::Working => true,
                SubagentStatus::Removed => row.outcome == Some(GenerationOutcome::Failed),
                SubagentStatus::Idle => {
                    row.outcome == Some(GenerationOutcome::Failed)
                        && row.generation_finished_at_unix_ms.is_some_and(|finished| {
                            kit_core::events::now_millis().saturating_sub(finished) < 4_000
                        })
                }
            })
    }

    /// Runs periodic maintenance and reports whether a new frame is needed.
    pub fn tick(&mut self) -> bool {
        let pending_count = self.elicitations.len();
        self.elicitations
            .retain(|pending| !pending.reply.is_closed());
        let forms_changed = self.elicitations.len() != pending_count;
        let mut notices_changed = self.expire_notices();
        if let Some(view) = self
            .child_focus
            .as_ref()
            .and_then(|id| self.child_views.get_mut(id))
        {
            notices_changed |= view.app.expire_notices();
        }
        let animated = self.has_tick_animation();
        let toast = self.toast.is_some();
        let agents = self.agents.len();
        self.tick_at(kit_core::events::now_millis());
        animated
            || forms_changed
            || notices_changed
            || toast != self.toast.is_some()
            || agents != self.agents.len()
    }

    fn tick_at(&mut self, now_unix_ms: u64) {
        self.tick = self.tick.wrapping_add(1);
        self.agents.retain(|_, row| {
            row.status != SubagentStatus::Removed
                || row.outcome != Some(GenerationOutcome::Failed)
                || row
                    .generation_finished_at_unix_ms
                    .is_some_and(|finished| now_unix_ms.saturating_sub(finished) < 4_000)
        });
        self.clamp_agents_scroll();
        if self
            .toast
            .as_ref()
            .is_some_and(|(_, at)| at.elapsed() >= Duration::from_secs(4))
        {
            self.toast = None;
        }
    }

    /// The tool call the graph pane should show: the running one, else the
    /// most recent, so a finished program stays readable.
    pub fn focus_call(&self) -> Option<&ToolCall> {
        if let Some(index) = self.transcript_focus_index
            && let Some(Block::Tool(call)) = self.blocks.get(index)
            && self
                .focused_call_id
                .as_ref()
                .is_none_or(|id| id == &call.id)
        {
            return Some(call);
        }
        // Public transcript fields are used by tests for direct setup. Normal
        // production mutations keep the index above aligned.
        if self.transcript_revisions.len() != self.blocks.len() || self.focused_call_id.is_some() {
            if let Some(id) = &self.focused_call_id
                && let Some(call) = self.blocks.iter().rev().find_map(|block| match block {
                    Block::Tool(call) if &call.id == id => Some(call.as_ref()),
                    _ => None,
                })
            {
                return Some(call);
            }
            return self.blocks.iter().rev().find_map(|block| match block {
                Block::Tool(call) => Some(call.as_ref()),
                _ => None,
            });
        }
        None
    }

    fn newest_foreground_compose(&self) -> Option<&ToolCall> {
        self.blocks.iter().rev().find_map(|block| match block {
            Block::Tool(call)
                if call.title == agentkit_tool_compose::COMPOSE_TOOL_NAME
                    && call.running()
                    && !call.backgrounded =>
            {
                Some(call.as_ref())
            }
            _ => None,
        })
    }

    pub fn show_agents(&self) -> bool {
        self.agents_visible
    }

    pub fn toggle_agents(&mut self) {
        self.agents_visible = !self.agents_visible;
        self.clamp_agents_scroll();
    }

    pub fn agent_name(&self, id: &str) -> Option<&str> {
        self.agents.get(id).map(|row| row.name.as_str())
    }

    pub fn agent_tree_rows(&self) -> Vec<AgentTreeRow<'_>> {
        fn status_rank(status: SubagentStatus) -> u8 {
            match status {
                SubagentStatus::Starting => 0,
                SubagentStatus::Working => 1,
                SubagentStatus::Idle => 2,
                SubagentStatus::Removed => 3,
            }
        }

        fn compare_rows(left: &&AgentRow, right: &&AgentRow) -> std::cmp::Ordering {
            (
                status_rank(left.status),
                left.created_at_unix_ms,
                left.id.as_str(),
            )
                .cmp(&(
                    status_rank(right.status),
                    right.created_at_unix_ms,
                    right.id.as_str(),
                ))
        }

        fn ancestry_is_acyclic<'a>(
            row: &'a AgentRow,
            agents: &'a HashMap<String, AgentRow>,
            seen: &mut HashSet<&'a str>,
        ) -> bool {
            seen.clear();
            let mut current = row;
            while let Some(parent) = current
                .parent_id
                .as_deref()
                .and_then(|parent_id| agents.get(parent_id))
            {
                if !seen.insert(current.id.as_str()) {
                    return false;
                }
                current = parent;
            }
            seen.insert(current.id.as_str())
        }

        fn append_subtree<'a>(
            row: &'a AgentRow,
            children: &HashMap<&str, Vec<&'a AgentRow>>,
            ancestors: &mut Vec<bool>,
            has_next_sibling: bool,
            missing_parent: bool,
            rows: &mut Vec<AgentTreeRow<'a>>,
        ) {
            rows.push(AgentTreeRow {
                row,
                depth: ancestors.len(),
                ancestor_has_next_sibling: ancestors.clone(),
                has_next_sibling,
                missing_parent,
            });
            if let Some(descendants) = children.get(row.id.as_str()) {
                ancestors.push(has_next_sibling);
                for (index, descendant) in descendants.iter().enumerate() {
                    append_subtree(
                        descendant,
                        children,
                        ancestors,
                        index + 1 < descendants.len(),
                        false,
                        rows,
                    );
                }
                ancestors.pop();
            }
        }

        let mut roots = Vec::with_capacity(self.agents.len());
        let mut children: HashMap<&str, Vec<&AgentRow>> = HashMap::new();
        let mut seen: HashSet<&str> = HashSet::new();
        for row in self.agents.values() {
            let Some(parent_id) = row.parent_id.as_deref() else {
                roots.push(row);
                continue;
            };
            if self.agents.contains_key(parent_id)
                && ancestry_is_acyclic(row, &self.agents, &mut seen)
            {
                children.entry(parent_id).or_default().push(row);
            } else {
                roots.push(row);
            }
        }
        roots.sort_by(compare_rows);
        for siblings in children.values_mut() {
            siblings.sort_by(compare_rows);
        }

        let mut rows = Vec::with_capacity(self.agents.len());
        let mut ancestors = Vec::new();
        for (index, root) in roots.iter().enumerate() {
            append_subtree(
                root,
                &children,
                &mut ancestors,
                index + 1 < roots.len(),
                root.parent_id
                    .as_deref()
                    .is_some_and(|parent_id| !self.agents.contains_key(parent_id)),
                &mut rows,
            );
        }
        rows
    }

    /// Reported child costs only: unknown costs are not counted as zero.
    pub fn subagent_cost_totals(&self) -> std::collections::BTreeMap<String, f64> {
        let mut totals = std::collections::BTreeMap::new();
        for cost in self.agent_costs.values() {
            if let Some(total) = totals.get_mut(&cost.currency) {
                *total += cost.amount;
            } else {
                // Add to +0.0 so a lone -0.0 still renders as positive zero.
                totals.insert(cost.currency.clone(), 0.0 + cost.amount);
            }
        }
        totals
    }

    /// Harness marks only earn their column when the roster mixes vendors.
    pub fn agents_all_kit(&self) -> bool {
        self.agents
            .values()
            .all(|row| row.vendor == HarnessVendor::Kit)
    }

    pub fn agent_counts(&self) -> AgentCounts {
        self.agents
            .values()
            .fold(AgentCounts::default(), |mut counts, row| {
                match row.status {
                    SubagentStatus::Starting => counts.starting += 1,
                    SubagentStatus::Working => counts.working += 1,
                    SubagentStatus::Idle => counts.idle += 1,
                    SubagentStatus::Removed => return counts,
                }
                counts.total += 1;
                counts
            })
    }

    pub fn agents_scroll(&self) -> usize {
        self.agents_scroll
    }

    pub fn set_agents_viewport(&mut self, area: Rect, visible_rows: usize) {
        self.agents_area = area;
        self.agents_viewport = visible_rows;
        self.clamp_agents_scroll();
    }

    fn clamp_agents_scroll(&mut self) {
        self.agents_scroll = self
            .agents_scroll
            .min(self.agents.len().saturating_sub(self.agents_viewport));
    }

    fn scroll_agents_by(&mut self, rows: isize) {
        let top = self.agents.len().saturating_sub(self.agents_viewport);
        self.agents_scroll = self.agents_scroll.saturating_add_signed(rows).min(top);
    }

    pub fn elapsed(&self) -> Option<u64> {
        observed_duration(self.turn_started, Some(Instant::now()))
    }

    fn observed_at(&self) -> Option<Instant> {
        self.observation_time
            .unwrap_or_else(|| Some(Instant::now()))
    }

    fn stop_turn_timer(&mut self) -> Option<u64> {
        observed_duration(self.turn_started.take(), self.observed_at())
    }

    pub(super) fn live_notices(&self) -> impl Iterator<Item = &str> {
        self.notices
            .iter()
            .filter(|(_, at)| at.elapsed() < Duration::from_secs(4))
            .map(|(text, _)| text.as_str())
    }

    fn expire_notices(&mut self) -> bool {
        let before = self.notices.len();
        self.notices
            .retain(|(_, at)| at.elapsed() < Duration::from_secs(4));
        before != self.notices.len()
    }

    pub fn toast_text(&self) -> Option<&str> {
        self.toast
            .as_ref()
            .filter(|(_, at)| at.elapsed() < Duration::from_secs(4))
            .map(|(text, _)| text.as_str())
    }

    pub(super) fn toast(&mut self, text: impl Into<String>) {
        self.toast = Some((text.into(), Instant::now()));
    }

    fn apply_agent_parts(&mut self, id: String, incoming: Vec<AgentPart>, append: bool) {
        self.close_thought();
        self.collapse_last_tool_output();
        let existing =
            self.message_blocks.get(&id).copied().filter(|&index| {
                matches!(self.blocks[index], Block::Agent(_) | Block::AgentParts(_))
            });
        let previous = existing
            .map(|index| match &mut self.blocks[index] {
                Block::Agent(text) => vec![AgentPart::Text(std::mem::take(text))],
                Block::AgentParts(parts) => std::mem::take(parts),
                _ => Vec::new(),
            })
            .unwrap_or_default();
        let previous_text = if append {
            String::new()
        } else {
            previous
                .iter()
                .filter_map(|part| match part {
                    AgentPart::Text(text) => Some(text.as_str()),
                    AgentPart::Image(_) => None,
                })
                .collect::<String>()
        };
        if !append {
            let released = previous
                .iter()
                .map(|part| match part {
                    AgentPart::Image(image) => image.data.len(),
                    AgentPart::Text(_) => 0,
                })
                .sum::<usize>();
            self.retained_image_source_bytes =
                self.retained_image_source_bytes.saturating_sub(released);
        }
        let mut parts = if append { previous } else { Vec::new() };
        let mut added_text = String::new();
        for part in incoming {
            let part = match part {
                AgentPart::Image(image) => {
                    let retained = self
                        .retained_image_source_bytes
                        .saturating_add(image.data.len());
                    if retained <= MAX_RETAINED_IMAGE_SOURCE_BYTES {
                        self.retained_image_source_bytes = retained;
                        AgentPart::Image(image)
                    } else {
                        AgentPart::Text("[Image]".into())
                    }
                }
                part => part,
            };
            match part {
                AgentPart::Text(text) => {
                    added_text.push_str(&text);
                    if let Some(AgentPart::Text(previous)) = parts.last_mut() {
                        previous.push_str(&text);
                    } else {
                        parts.push(AgentPart::Text(text));
                    }
                }
                part => parts.push(part),
            }
        }
        if !append && existing.is_some() {
            if self.latest_agent_source.ends_with(&previous_text) {
                self.latest_agent_source
                    .truncate(self.latest_agent_source.len() - previous_text.len());
                self.latest_agent_source.push_str(&added_text);
            } else {
                self.latest_agent_source = added_text;
            }
        } else if self.agent_stream_sealed {
            self.latest_agent_source = added_text;
        } else {
            self.latest_agent_source.push_str(&added_text);
        }
        self.agent_stream_sealed = false;
        let block = if parts.iter().any(|part| matches!(part, AgentPart::Image(_))) {
            Block::AgentParts(parts)
        } else {
            Block::Agent(
                parts
                    .into_iter()
                    .filter_map(|part| match part {
                        AgentPart::Text(text) => Some(text),
                        AgentPart::Image(_) => None,
                    })
                    .collect(),
            )
        };
        if let Some(index) = existing {
            self.blocks[index] = block;
            if !append && let Some(Some(cached)) = self.transcript_cache.get_mut(index) {
                cached.prefix_valid = false;
            }
            self.mark_block_dirty(index);
        } else {
            self.push_block(block);
            self.message_blocks.insert(id, self.blocks.len() - 1);
        }
    }

    fn apply_message(
        &mut self,
        id: String,
        mut text: String,
        images: Vec<UserImage>,
        append: bool,
        role: MessageRole,
    ) {
        if !append
            && matches!(role, MessageRole::Agent)
            && self
                .message_blocks
                .get(&id)
                .is_some_and(|&index| matches!(self.blocks[index], Block::AgentParts(_)))
        {
            self.apply_agent_parts(id, vec![AgentPart::Text(text)], append);
            return;
        }
        if !text.is_empty() || !images.is_empty() {
            self.collapse_last_tool_output();
        }
        if matches!(role, MessageRole::User)
            && let Some(number) = max_attachment_number(&text)
        {
            self.submitted_attachment = self.submitted_attachment.max(number);
            self.next_attachment = self.next_attachment.max(self.submitted_attachment);
        }
        let mut images = images;
        for index in 0..images.len() {
            let image = &images[index];
            if image
                .source_uri
                .as_deref()
                .is_none_or(|uri| uri.starts_with("file:"))
            {
                let uri = self.attachment_cache.image_uri(image.key);
                let old_len = text.len();
                let label = replace_image_uri_on_line(
                    &mut text,
                    image.line,
                    image.source_uri.as_deref(),
                    uri.as_deref(),
                );
                if let Some(label) = label {
                    // Later rewrites may precede already associated labels (ACP
                    // image order need not match text order).
                    for previous in &mut images[..index] {
                        if let Some(range) = &mut previous.open_label
                            && range.start >= label.end
                        {
                            range.start = range.start + text.len() - old_len;
                            range.end = range.end + text.len() - old_len;
                        }
                    }
                    images[index].open_label = uri.is_none().then_some(label);
                }
            }
        }
        let existing_index = self.message_blocks.get(&id).copied();
        if !append
            && matches!(role, MessageRole::User)
            && let Some(index) = existing_index
            && let Block::User(existing) = &self.blocks[index]
        {
            let replaced = existing
                .images
                .iter()
                .map(|image| image.data.len())
                .sum::<usize>();
            self.retained_image_source_bytes =
                self.retained_image_source_bytes.saturating_sub(replaced);
        }
        let source_count = images.len();
        images.retain(|image| {
            let retained = self
                .retained_image_source_bytes
                .saturating_add(image.data.len());
            if retained > MAX_RETAINED_IMAGE_SOURCE_BYTES {
                false
            } else {
                self.retained_image_source_bytes = retained;
                true
            }
        });
        // Notify once per session; later messages and resume replays stay quiet.
        if images.len() < source_count && !self.image_source_limit_noticed {
            self.image_source_limit_noticed = true;
            self.toast("image source limit reached; start a new session to retain more images");
        }
        if let Some(index) = existing_index {
            let mut changed = false;
            match (&mut self.blocks[index], role) {
                (Block::User(existing), MessageRole::User) => {
                    if append {
                        let last_line = if existing.images.is_empty() && images.is_empty() {
                            0
                        } else {
                            existing.text.bytes().filter(|&byte| byte == b'\n').count()
                        };
                        let mut line_offset = last_line;
                        let follows_image =
                            existing.images.iter().any(|image| image.line == last_line);
                        let starts_image = !images.is_empty();
                        if !existing.text.is_empty()
                            && !existing.text.ends_with('\n')
                            && !text.starts_with('\n')
                            && !text.is_empty()
                            && (follows_image || starts_image)
                        {
                            existing.text.push('\n');
                            line_offset += 1;
                        }
                        let byte_offset = existing.text.len();
                        existing.text.push_str(&text);
                        for image in &mut images {
                            if let Some(range) = &mut image.open_label {
                                range.start += byte_offset;
                                range.end += byte_offset;
                            }
                            image.line += line_offset;
                        }
                        existing.images.extend(std::mem::take(&mut images));
                    } else {
                        existing.text = text.clone();
                        existing.images = std::mem::take(&mut images);
                    }
                    changed = true;
                }
                (Block::AgentParts(parts), MessageRole::Agent) => {
                    if let Some(AgentPart::Text(previous)) = parts.last_mut() {
                        previous.push_str(&text);
                    } else {
                        parts.push(AgentPart::Text(text.clone()));
                    }
                    self.latest_agent_source.push_str(&text);
                    changed = true;
                }
                (Block::Agent(existing), MessageRole::Agent) => {
                    if append {
                        existing.push_str(&text);
                        self.latest_agent_source.push_str(&text);
                    } else {
                        if self.latest_agent_source.ends_with(existing.as_str()) {
                            self.latest_agent_source
                                .truncate(self.latest_agent_source.len() - existing.len());
                            self.latest_agent_source.push_str(&text);
                        } else {
                            self.latest_agent_source = text.clone();
                        }
                        *existing = text.clone();
                        if let Some(Some(cached)) = self.transcript_cache.get_mut(index) {
                            cached.prefix_valid = false;
                        }
                    }
                    changed = true;
                }
                (Block::Thought { text: existing, .. }, MessageRole::Thought) => {
                    if append {
                        existing.push_str(&text);
                    } else {
                        *existing = text.clone();
                    }
                    changed = true;
                }
                _ => {}
            }
            if changed {
                self.mark_block_dirty(index);
                return;
            }
        }

        match role {
            MessageRole::User => {
                self.close_thought();
                self.agent_stream_sealed = true;
                self.push_block(Block::User(UserMessage { text, images }));
            }
            MessageRole::Agent => {
                self.close_thought();
                if self.agent_stream_sealed {
                    self.latest_agent_source = text.clone();
                } else {
                    self.latest_agent_source.push_str(&text);
                }
                self.agent_stream_sealed = false;
                self.push_block(Block::Agent(text));
            }
            MessageRole::Thought => self.push_block(Block::Thought {
                text,
                started: self.observed_at(),
                millis: None,
                closed: false,
            }),
        }
        self.message_blocks.insert(id, self.blocks.len() - 1);
    }

    fn finish_with_stop_reason(&mut self, reason: Option<StopReason>) {
        let detail = self.turn_failure.take();
        let failure = || (false, Some(detail.unwrap_or_else(|| "turn failed".into())));
        let (successful, notice) = match reason {
            Some(StopReason::EndTurn) => (true, None),
            Some(StopReason::Cancelled) => (false, Some("turn interrupted".into())),
            Some(StopReason::MaxTokens) => (
                false,
                Some("turn stopped: maximum token limit reached".into()),
            ),
            Some(StopReason::MaxTurnRequests) => (
                false,
                Some("turn stopped: maximum turn-request limit reached".into()),
            ),
            Some(StopReason::Refusal) => (false, Some("turn refused".into())),
            Some(StopReason::Other(reason)) if reason.stop_reason == "_error" => failure(),
            Some(StopReason::Error(_)) => failure(),
            Some(StopReason::Other(reason)) => {
                (false, Some(format!("turn stopped: {}", reason.stop_reason)))
            }
            Some(_) => (false, Some("turn stopped for an unknown reason".into())),
            None => (false, Some("turn stopped without a reason".into())),
        };
        self.finish_turn_with_outcome(successful, notice);
    }

    fn finish_turn_with_outcome(&mut self, successful: bool, notice: Option<String>) {
        if self.phase == Phase::Idle {
            self.agent_stream_sealed = true;
            return;
        }
        self.close_thought();
        self.agent_stream_sealed = true;
        let at = self.observed_at();
        let turn_millis = self.stop_turn_timer();
        self.phase = Phase::Idle;
        self.compacting = false;
        // Only running calls can need terminalization. Historical calls cannot
        // change here, and need not walk their ancestor chains again.
        let candidates: Vec<_> = self.transcript_dynamic.iter().copied().collect();
        let mut finished = Vec::new();
        for index in candidates {
            if self.has_background_ancestor(index) {
                continue;
            }
            if let Block::Tool(call) = &mut self.blocks[index]
                && call.running()
                && !call.backgrounded
            {
                call.status = if successful {
                    ToolCallStatus::Completed
                } else {
                    ToolCallStatus::Failed
                };
                call.finalize_terminal_state(at);
                finished.push(index);
            }
        }
        for index in finished {
            self.mark_block_dirty(index);
            self.reclassify_dynamic(index);
        }
        if let Some(notice) = notice {
            self.note(notice);
        }
        let background = self.background_call_count();
        let since_prompt = if self.prompt_seen {
            observed_duration(self.prompt_started, at)
        } else {
            turn_millis
        };
        self.push_block(Block::TurnDuration {
            background,
            since_prompt,
        });
    }

    /// Top-level calls that detached from their turn and are still running.
    pub fn background_calls_iter(&self) -> impl Iterator<Item = &ToolCall> {
        // The ordered dynamic index includes every running call, including
        // detached calls; preserve transcript order without scanning history.
        self.transcript_dynamic
            .iter()
            .filter_map(|&index| match &self.blocks[index] {
                Block::Tool(call)
                    if call.parent_id.is_none() && call.backgrounded && call.running() =>
                {
                    Some(call.as_ref())
                }
                _ => None,
            })
    }

    pub fn background_call_count(&self) -> usize {
        self.background_calls_iter().count()
    }

    #[cfg(test)]
    pub fn background_calls(&self) -> Vec<&ToolCall> {
        self.background_calls_iter().collect()
    }

    fn set_session_title(&mut self, session_id: &str, title: Option<String>) {
        if let Some(entry) = self
            .session_choices
            .iter_mut()
            .find(|entry| entry.id == session_id)
        {
            entry.title.clone_from(&title);
        }
        if self.session_id.as_deref() == Some(session_id) {
            self.live_session_title = Some(title);
        }
    }

    /// Prefer the live ACP title over a catalog snapshot, then the first prompt.
    pub fn session_title(&self) -> Option<String> {
        let title = self.live_session_title.as_ref().or_else(|| {
            let id = self.session_id.as_ref()?;
            self.session_choices
                .iter()
                .find(|entry| &entry.id == id)
                .map(|entry| &entry.title)
        });
        if let Some(Some(title)) = title {
            return Some(title.clone());
        }
        self.blocks.iter().find_map(|block| match block {
            Block::User(message) => {
                use unicode_segmentation::UnicodeSegmentation;
                use unicode_width::UnicodeWidthStr;
                // Header truncates to 48 columns (`truncate_to_width(&title, 48)`).
                // Stop 1 column past 48 so ellipsis detection stays exact without
                // scanning or copying multi-KB prompts or splitting combining marks.
                const TITLE_PREVIEW_COLUMNS: usize = 49;
                let mut text = String::new();
                let mut columns = 0usize;
                'words: for word in message.text.split_whitespace() {
                    if !text.is_empty() {
                        if columns >= TITLE_PREVIEW_COLUMNS {
                            break;
                        }
                        text.push(' ');
                        columns += 1;
                    }
                    for grapheme in word.graphemes(true) {
                        let width = grapheme.width();
                        if columns >= TITLE_PREVIEW_COLUMNS {
                            break 'words;
                        }
                        text.push_str(grapheme);
                        columns += width;
                    }
                }
                (!text.is_empty()).then_some(text)
            }
            _ => None,
        })
    }

    pub(super) fn apply_materialized(&mut self, update: Update, images: Vec<MaterializedImage>) {
        if let Update::GatewayRecovery(event) = update {
            self.apply_recovery(event, images);
            return;
        }
        if matches!(update, Update::OpenUserImage(_)) {
            use super::attachment::RetainOpenedError;
            let result = images
                .into_iter()
                .next()
                .ok_or(RetainOpenedError::InvalidPath)
                .and_then(|image| self.attachment_cache.retain_opened(image));
            match result {
                Ok(uri) => open_url(&uri),
                Err(RetainOpenedError::Exhausted) => {
                    self.toast("image open limit reached; start a new session to open more images")
                }
                Err(RetainOpenedError::InvalidPath) => self.toast("image could not be opened"),
            }
            return;
        }
        for image in images {
            self.attachment_cache.admit(image);
        }
        self.apply(update);
    }

    pub fn apply(&mut self, update: Update) {
        self.apply_at(update, self.observed_at());
    }

    /// Apply a transcript event at its original observation time. Missing timing
    /// remains unknown; it must never be substituted with the replay clock.
    pub fn apply_at(&mut self, update: Update, at: Option<Instant>) {
        let previous = self.observation_time.replace(at);
        self.apply_observed(update);
        self.observation_time = previous;
    }

    /// Stop clocks after a caught-up, inactive replay that lacks terminal events.
    /// This records neither a successful outcome nor a fabricated finish time.
    /// A later real terminal update can still supply the missing boundary.
    pub fn finish_replay_incomplete(&mut self) {
        let mut changed = Vec::new();
        for (index, block) in self.blocks.iter_mut().enumerate() {
            match block {
                Block::Thought { millis, closed, .. } if !*closed => {
                    *millis = None;
                    *closed = true;
                    changed.push(index);
                }
                Block::Tool(call) if call.running() && !call.timing_closed => {
                    call.finished = None;
                    call.timing_closed = true;
                    changed.push(index);
                }
                _ => {}
            }
        }
        for index in changed {
            self.mark_block_dirty(index);
            self.reclassify_dynamic(index);
        }
        if self.phase != Phase::Idle {
            self.push_block(Block::TurnDuration {
                background: self.background_call_count(),
                since_prompt: None,
            });
        }
        self.turn_started = None;
        self.phase = Phase::Idle;
        self.compacting = false;
        self.agent_stream_sealed = true;
    }

    fn apply_observed(&mut self, update: Update) {
        let at = self.observed_at();
        match update {
            Update::SubagentSession { root, notification } => {
                self.apply_subagent_session(&root, *notification)
            }
            Update::Elicitation(pending) => {
                self.elicitations
                    .retain(|pending| !pending.reply.is_closed());
                if !pending.reply.is_closed() {
                    self.elicitations.push_back(pending);
                }
            }
            Update::GatewayRecovery(event) => self.apply_recovery(event, Vec::new()),
            Update::ChildSteerFinished {
                id,
                generation,
                result,
            } => self.child_steer_finished(&id, generation, result),
            Update::OpenUserImage(_) => {}
            Update::HookNotice(text) => self.note(text),
            Update::TurnFailure(detail) => self.turn_failure = Some(detail),
            Update::Notice(text) => {
                // ACP notices have no stable identity. Refresh exact duplicates
                // and show the newest three distinct messages, newest first.
                self.notices.retain(|(previous, _)| previous != &text);
                self.notices.truncate(2);
                self.notices.push_front((text, Instant::now()));
            }
            Update::A2aAddress(address) => self.a2a = address,
            Update::SessionCatalog(result) => {
                self.session_catalog_pending = false;
                match result {
                    Ok(entries) if entries.is_empty() => {
                        self.toast("no sessions found for this workspace");
                    }
                    Ok(mut entries) => {
                        // A scan may have started before the latest ACP notification.
                        if let (Some(id), Some(title)) =
                            (&self.session_id, &self.live_session_title)
                            && let Some(entry) = entries.iter_mut().find(|entry| &entry.id == id)
                        {
                            entry.title.clone_from(title);
                        }
                        let (ordered, rows) = arrange_session_lineage(entries);
                        self.session_choices = ordered;
                        self.session_choice_rows = rows;
                        self.file_picker = None;
                        self.session_dialog = Some(SessionDialog {
                            selected: 0,
                            rename: None,
                        });
                    }
                    Err(error) => self.toast(format!("could not list sessions: {error}")),
                }
            }
            Update::SessionTitle { session_id, title } => {
                if self.session_id.as_ref() == Some(&session_id) {
                    self.set_session_title(&session_id, title);
                }
            }
            Update::SessionRenamed {
                session_id,
                display_name,
                result,
            } => match result {
                Ok(title) => {
                    // ACP can publish a generated title after the clear commits
                    // but before its worker returns the earlier prompt excerpt.
                    if let Some(dialog) = &mut self.session_dialog
                        && let Some(SessionRename::Clearing { previous_title }) =
                            dialog.rename.take()
                        && let Some(entry) = self.session_choices.get(dialog.selected)
                        && entry.id == session_id
                        && entry.title != previous_title
                    {
                        return;
                    }
                    self.set_session_title(&session_id, title);
                }
                Err(error) => {
                    if let Some(dialog) = &mut self.session_dialog {
                        dialog.rename = Some(match display_name {
                            Some(name) => SessionRename::Editing(name),
                            None => SessionRename::ConfirmClear,
                        });
                    }
                    self.toast(format!("could not rename session: {error}"));
                }
            },
            Update::FileMatches { revision, result } => {
                if self
                    .file_picker
                    .as_ref()
                    .is_none_or(|dialog| dialog.revision != revision)
                {
                    return;
                }
                match result {
                    Ok(matches) => {
                        if let Some(dialog) = &mut self.file_picker {
                            dialog.matches = matches;
                            dialog.selected =
                                dialog.selected.min(dialog.matches.len().saturating_sub(1));
                            dialog.status = FilePickerStatus::Ready;
                        }
                    }
                    Err(error) => {
                        self.file_picker = None;
                        self.toast(format!("file search failed: {error}"));
                    }
                }
            }
            Update::AvailableCommands {
                session_id,
                commands,
            } => {
                if self.session_id.as_deref() == Some(session_id.as_str()) {
                    self.available_commands = commands;
                    self.sync_command_completion();
                }
            }
            Update::PromptSettled { id, result } => self.finish_prompt(&id, result),
            Update::UserMessage {
                id,
                text,
                images,
                append,
            } => {
                let new_message = !self.message_blocks.contains_key(&id);
                if new_message {
                    self.prompt_seen = true;
                    self.prompt_started = at;
                }
                self.apply_message(id, text, images, append, MessageRole::User);
            }
            Update::AgentImage { id, image, append } => {
                self.apply_agent_parts(id, vec![AgentPart::Image(image)], append);
            }
            Update::AgentParts { id, parts } => {
                self.apply_agent_parts(id, parts, false);
            }
            Update::AgentMessage { id, text, append } => {
                self.apply_message(id, text, Vec::new(), append, MessageRole::Agent);
            }
            Update::AgentThought { id, text, append } => {
                self.apply_message(id, text, Vec::new(), append, MessageRole::Thought);
            }
            Update::SessionCursor {
                cursor_id,
                anchor,
                forkable,
            } => {
                self.apply_cursor_update(cursor_id, anchor, forkable);
            }
            Update::ToolParent { id, parent } => {
                if let Some(index) = self.call_index(&id)
                    && let Block::Tool(call) = &mut self.blocks[index]
                    && call.parent_id != parent
                {
                    let old = std::mem::replace(&mut call.parent_id, parent.clone());
                    if let Some(old) = old
                        && let Some(children) = self.tool_dependents.get_mut(&old)
                    {
                        children.remove(&index);
                        if children.is_empty() {
                            self.tool_dependents.remove(&old);
                        }
                    }
                    if let Some(parent) = parent {
                        self.tool_dependents
                            .entry(parent)
                            .or_default()
                            .insert(index);
                    }
                    self.mark_block_dirty(index);
                    self.refresh_tool_groups(index);
                }
            }
            Update::ToolStarted {
                id,
                title,
                kind,
                script,
                backgrounded,
            } => {
                self.close_thought();
                // A late parent attaches an already visible child; do not steal
                // that child's selection just because its owner arrived later.
                if self
                    .focus_call()
                    .is_none_or(|call| call.parent_id.as_deref() != Some(id.as_str()))
                {
                    self.prepare_focused_call(id.clone());
                }
                let expanded = title == agentkit_tool_compose::COMPOSE_TOOL_NAME;
                self.push_block(Block::Tool(Box::new(ToolCall {
                    id,
                    parent_id: None,
                    child_page: 0,
                    title,
                    kind,
                    status: ToolCallStatus::Pending,
                    started: at,
                    finished: None,
                    timing_closed: false,
                    script: super::source::bounded_source(script.unwrap_or_default()),
                    output: Vec::new(),
                    output_line_count: 0,
                    images: Vec::new(),
                    intent: None,
                    expanded,
                    compose_view: ComposeView::Output,
                    expansion_explicit: false,
                    backgrounded,
                })));
            }
            Update::ToolPatched {
                id,
                title,
                kind,
                status,
                script,
                output,
                images,
                append_output,
                intent,
                backgrounded,
            } => {
                if self.call_index(&id).is_none() {
                    self.apply(Update::ToolStarted {
                        id: id.clone(),
                        title: title.clone().unwrap_or_else(|| "Tool".into()),
                        kind: kind.clone().unwrap_or_default(),
                        script: script.clone(),
                        backgrounded,
                    });
                    // A terminal-only observation proves the end, not the start.
                    // Keep the event clock for other boundaries (such as closing
                    // reasoning), but do not manufacture a zero-length tool run.
                    if matches!(
                        status,
                        Some(ToolCallStatus::Completed | ToolCallStatus::Failed)
                    ) && let Some(index) = self.call_index(&id)
                        && let Block::Tool(call) = &mut self.blocks[index]
                    {
                        call.started = None;
                    }
                }
                if let Some(images) = images
                    && let Some(index) = self.call_index(&id)
                    && let Block::Tool(call) = &mut self.blocks[index]
                {
                    if !append_output {
                        let replaced = call
                            .images
                            .iter()
                            .map(|image| image.data.len())
                            .sum::<usize>();
                        self.retained_image_source_bytes =
                            self.retained_image_source_bytes.saturating_sub(replaced);
                        call.images.clear();
                    }
                    for image in images {
                        if call.images.len() >= MAX_TOOL_IMAGES {
                            break;
                        }
                        if call.images.iter().any(|existing| existing.key == image.key) {
                            continue;
                        }
                        let retained = self
                            .retained_image_source_bytes
                            .saturating_add(image.data.len());
                        if retained <= MAX_RETAINED_IMAGE_SOURCE_BYTES {
                            self.retained_image_source_bytes = retained;
                            call.images.push(image);
                        }
                    }
                }
                let Some(call) = self.call_mut(&id) else {
                    return;
                };
                let was_compose = call.is_compose();
                let was_running = call.running();
                if let Some(title) = title {
                    if title == agentkit_tool_compose::COMPOSE_TOOL_NAME
                        && call.title != agentkit_tool_compose::COMPOSE_TOOL_NAME
                        && call.running()
                        && !call.expansion_explicit
                    {
                        call.expanded = true;
                    }
                    // ACP title patches describe the current operation, not a new
                    // tool identity. Keep compose's identity for its specialized view.
                    if call.is_compose() {
                        call.intent = (title != agentkit_tool_compose::COMPOSE_TOOL_NAME)
                            .then(|| title.trim().to_owned())
                            .filter(|title| !title.is_empty() && title != "Tool");
                    } else {
                        call.title = title;
                    }
                }
                if let Some(kind) = kind {
                    call.kind = kind;
                }
                if let Some(intent) = intent {
                    call.intent = intent;
                }
                if let Some(script) = script {
                    let script = super::source::bounded_source(script);
                    call.script = script;
                }
                if let Some(output) = output {
                    if append_output {
                        call.output_line_count = call
                            .output_line_count
                            .saturating_add(output.len())
                            .min(MAX_TOOL_OUTPUT_LINES);
                        let room = MAX_TOOL_OUTPUT_ROWS.saturating_sub(call.output.len());
                        if room > 0 {
                            call.output.extend(output.into_iter().take(room));
                        }
                    } else {
                        call.output_line_count = output.len().min(MAX_TOOL_OUTPUT_LINES);
                        call.output = output;
                        call.output.truncate(MAX_TOOL_OUTPUT_ROWS);
                        if call.output.capacity() > MAX_TOOL_OUTPUT_ROWS {
                            call.output.shrink_to_fit();
                        }
                    }
                }
                call.backgrounded |= backgrounded;
                if let Some(status) = status {
                    call.status = status;
                    if was_running && !call.running() {
                        call.finalize_terminal_state(at);
                    }
                }
                let identity_changed = was_compose != call.is_compose();
                let completed_background = was_running && !call.running() && call.backgrounded;
                // Autonomous output after a detached call starts a new agent stream.
                let landed = (completed_background && call.parent_id.is_none()).then(|| {
                    (
                        call.display_title().to_owned(),
                        call.elapsed(),
                        call.status == ToolCallStatus::Failed,
                    )
                });
                self.agent_stream_sealed |= completed_background;
                if let Some(index) = self.call_index(&id) {
                    if identity_changed {
                        self.refresh_tool_groups(index);
                    }
                    self.mark_block_dirty(index);
                    self.reclassify_dynamic(index);
                    // A result arriving after its turn ended is marked where it
                    // lands; the card itself stays back in its own turn.
                    if let Some((title, millis, failed)) = landed
                        && self.blocks[index + 1..]
                            .iter()
                            .any(|block| matches!(block, Block::TurnDuration { .. }))
                    {
                        self.push_block(Block::BackgroundResult {
                            title,
                            millis,
                            failed,
                        });
                    }
                }
            }
            Update::Usage { used, size, cost } => {
                match cost {
                    MaybeUndefined::Value(cost) if valid_cost(&cost) => self.cost = Some(cost),
                    MaybeUndefined::Null => self.cost = None,
                    _ => {}
                }
                self.usage = Some(ContextUsage { used, size });
            }
            Update::Runtime(event) => self.apply_runtime(event),
            Update::Log(line) => {
                self.logs.push(line);
                if self.logs.len() > 500 {
                    self.logs.drain(..self.logs.len() - 500);
                }
            }
            Update::ConfigOptions(_) => {}
            Update::State(state) => match state {
                StateUpdate::Running(_) | StateUpdate::RequiresAction(_) => {
                    if self.phase == Phase::Idle {
                        self.agent_stream_sealed = true;
                        self.turn_started = at;
                        self.turn_failure = None;
                    }
                    if self.phase != Phase::Cancelling {
                        self.phase = if matches!(state, StateUpdate::Running(_)) {
                            Phase::Working
                        } else {
                            Phase::Blocked
                        };
                    }
                    self.follow = true;
                    self.scroll = usize::MAX;
                }
                StateUpdate::Idle(idle) => self.finish_with_stop_reason(idle.stop_reason),
                _ => {}
            },
            Update::ProcessExited(error) => {
                self.mark_pending_outcome_unknown();
                self.elicitations.clear();
                self.clear_runtime_status();
                self.finish_turn_with_outcome(false, None);
                self.retire_active_agents_at(kit_core::events::now_millis());
                self.push_block(Block::Error(error));
            }
        }
        if self.follow {
            self.scroll = usize::MAX;
        }
    }

    pub(super) fn evict_transcript_cache(&mut self) {
        let resident = std::mem::take(&mut self.resident_transcript_blocks);
        for index in resident {
            if let Some(Some(cached)) = self.transcript_cache.get_mut(index) {
                let (freed_rows, freed_rewrap_lines, freed_rewrap_bytes) = cached.evict();
                self.cached_transcript_rows =
                    self.cached_transcript_rows.saturating_sub(freed_rows);
                self.rewrap_cached_lines =
                    self.rewrap_cached_lines.saturating_sub(freed_rewrap_lines);
                self.rewrap_cached_bytes =
                    self.rewrap_cached_bytes.saturating_sub(freed_rewrap_bytes);
            }
        }
    }

    fn clear_runtime_status(&mut self) {
        self.child_sessions.clear();
        for (id, view) in &mut self.child_views {
            view.disable("Child connection unavailable; retained transcript is read-only");
            if self.child_focus.as_deref() != Some(id.as_str()) {
                view.app.evict_transcript_cache();
            }
        }
        for row in self.agents.values_mut() {
            row.focus_can_steer = false;
        }
        self.agent_versions.clear();
        self.cleaned_agent_ids.clear();
        self.cleaned_agent_ancestors.clear();
        self.agents_scroll = 0;
        self.compacting = false;
        self.storage_pending = false;
        self.storage_exhausted = false;
    }

    fn apply_runtime(&mut self, event: RuntimeEvent) {
        self.apply_runtime_at(event, kit_core::events::now_millis());
    }

    fn apply_runtime_at(&mut self, event: RuntimeEvent, now_unix_ms: u64) {
        match event {
            RuntimeEvent::StorageStatus { pending, exhausted } => {
                self.storage_pending = pending;
                self.storage_exhausted = exhausted;
            }
            RuntimeEvent::CompactionStarted => {
                self.compacting = true;
            }
            RuntimeEvent::CompactionFinished {
                reason,
                ok,
                compacted,
                millis,
            } => {
                self.compacting = false;
                if ok && compacted {
                    self.usage = None;
                    self.push_block(Block::Compacted { reason, millis });
                }
            }
            RuntimeEvent::SubagentCapabilities {
                id,
                generation,
                can_steer,
            } => self.child_capabilities(&id, generation, can_steer),
            RuntimeEvent::SubagentStateChanged {
                id,
                name,
                status,
                outcome,
                generation,
                task,
                parent_id,
                parent_name,
                harness,
                vendor,
                model,
                created_at_unix_ms,
                generation_started_at_unix_ms,
                generation_finished_at_unix_ms,
            } => {
                if self.cleaned_agent_ids.contains(&id) {
                    if status == SubagentStatus::Removed {
                        self.agents.remove(&id);
                    }
                    return;
                }
                if parent_id.as_ref().is_some_and(|parent| {
                    self.cleaned_agent_ancestors.contains(parent)
                        || self.cleaned_agent_ids.contains(parent)
                }) {
                    self.cleaned_agent_ids.insert(id.clone());
                    self.agents.remove(&id);
                    return;
                }
                let incoming_rank = agent_status_rank(status);
                if self
                    .agent_versions
                    .get(&id)
                    .is_some_and(|current| (generation, incoming_rank) <= *current)
                {
                    return;
                }
                self.agent_versions
                    .insert(id.clone(), (generation, incoming_rank));
                if status == SubagentStatus::Removed {
                    self.remove_agent_descendants(&id);
                } else {
                    self.cleaned_agent_ancestors.remove(&id);
                }
                if status == SubagentStatus::Removed
                    && (outcome != Some(GenerationOutcome::Failed)
                        || generation_finished_at_unix_ms
                            .is_none_or(|finished| now_unix_ms.saturating_sub(finished) >= 4_000))
                {
                    self.agents.remove(&id);
                } else {
                    if !self.agents_auto_opened && status != SubagentStatus::Removed {
                        self.agents_visible = true;
                        self.agents_auto_opened = true;
                    }
                    // Usage arrives on its own event stream; a lifecycle
                    // transition must not blank a reading already shown.
                    let usage = self.agents.get(&id).and_then(|row| row.usage);
                    let previous = self.agents.get(&id);
                    let mut activity = previous.map(|row| row.activity.clone()).unwrap_or_default();
                    if previous.is_none_or(|row| row.generation != generation)
                        || matches!(status, SubagentStatus::Idle | SubagentStatus::Removed)
                    {
                        activity.clear_transient();
                    }

                    let focus_can_steer = previous
                        .is_some_and(|row| row.generation == generation && row.focus_can_steer)
                        && status == SubagentStatus::Working;
                    self.agents.insert(
                        id.clone(),
                        AgentRow {
                            focus_can_steer,
                            id: id.clone(),
                            name,
                            status,
                            outcome,
                            generation,
                            task,
                            parent_id,
                            parent_name,
                            harness,
                            vendor,
                            model,
                            created_at_unix_ms,
                            generation_started_at_unix_ms,
                            generation_finished_at_unix_ms,
                            usage,
                            cost: self.agent_costs.get(&id).cloned(),
                            activity,
                        },
                    );
                }
                self.child_lifecycle(&id, generation, status);
                self.clamp_agents_scroll();
            }
            RuntimeEvent::SubagentActivity { id, activity } => {
                if let Some(row) = self.agents.get_mut(&id)
                    && (matches!(activity, kit_core::events::SubagentActivity::Title { .. })
                        || matches!(
                            row.status,
                            SubagentStatus::Starting | SubagentStatus::Working
                        ))
                {
                    row.activity.apply(activity);
                }
            }
            RuntimeEvent::SubagentUsage {
                id,
                used,
                size,
                cost,
            } => {
                match cost {
                    MaybeUndefined::Value(cost) if valid_cost(&cost) => {
                        self.agent_costs.insert(id.clone(), cost.clone());
                        if let Some(view) = self.child_views.get_mut(&id) {
                            view.app.cost = Some(cost.clone());
                        }
                        if let Some(row) = self.agents.get_mut(&id) {
                            row.cost = Some(cost);
                        }
                    }
                    MaybeUndefined::Null => {
                        self.agent_costs.remove(&id);
                        if let Some(view) = self.child_views.get_mut(&id) {
                            view.app.cost = None;
                        }
                        if let Some(row) = self.agents.get_mut(&id) {
                            row.cost = None;
                        }
                    }
                    _ => {}
                }
                if let Some(view) = self.child_views.get_mut(&id) {
                    view.app.usage = Some(ContextUsage { used, size });
                }
                if let Some(row) = self.agents.get_mut(&id) {
                    row.usage = Some(ContextUsage { used, size });
                }
            }
        }
    }

    /// A removed subagent takes its whole subtree with it, including
    /// descendants announced after the removal.
    fn remove_agent_descendants(&mut self, ancestor_id: &str) {
        let mut removed = HashSet::new();
        loop {
            let before = removed.len();
            for row in self.agents.values() {
                if row.id != ancestor_id
                    && row
                        .parent_id
                        .as_deref()
                        .is_some_and(|parent| parent == ancestor_id || removed.contains(parent))
                {
                    removed.insert(row.id.clone());
                }
            }
            if removed.len() == before {
                break;
            }
        }
        for id in &removed {
            if let Some(view) = self.child_views.get_mut(id) {
                view.disable("Child removed; retained transcript is read-only");
                if self.child_focus.as_deref() != Some(id.as_str()) {
                    view.app.evict_transcript_cache();
                }
            }
        }
        self.agents.retain(|id, _| !removed.contains(id));
        self.cleaned_agent_ancestors.insert(ancestor_id.to_owned());
        self.cleaned_agent_ids.extend(removed);
        self.clamp_agents_scroll();
    }

    pub(super) fn tool_call(&self, id: &str) -> Option<&ToolCall> {
        self.call_index(id)
            .and_then(|index| match &self.blocks[index] {
                Block::Tool(call) => Some(call.as_ref()),
                _ => None,
            })
    }

    fn call_index(&self, id: &str) -> Option<usize> {
        self.tool_indices.get(id).copied()
    }

    fn call_mut(&mut self, id: &str) -> Option<&mut ToolCall> {
        let index = self.call_index(id)?;
        self.mark_block_dirty(index);
        match &mut self.blocks[index] {
            Block::Tool(call) => Some(call),
            _ => None,
        }
    }

    /// Resolve explicit ACP edges, memoizing paths only for this affected update.
    /// Missing ancestors and cycles leave calls visible without a displayed owner.
    fn compose_root(
        &self,
        index: usize,
        resolved: &mut HashMap<usize, Option<usize>>,
    ) -> Option<usize> {
        let mut path = HashSet::new();
        let mut cursor = index;
        let root = loop {
            if let Some(root) = resolved.get(&cursor) {
                break *root;
            }
            if !path.insert(cursor) {
                break None;
            }
            let Block::Tool(call) = &self.blocks[cursor] else {
                break None;
            };
            let Some(parent) = &call.parent_id else {
                break call.is_compose().then_some(cursor);
            };
            let Some(&parent) = self.tool_indices.get(parent) else {
                break None;
            };
            cursor = parent;
        };
        for index in path {
            resolved.insert(index, root);
        }
        root
    }

    /// Only descendants of an arriving/reparented/renamed call can change owner.
    /// Reverse edges include unresolved parents, so arrivals attach existing orphans.
    fn refresh_tool_groups(&mut self, index: usize) {
        let mut affected = BTreeSet::new();
        let mut pending = vec![index];
        while let Some(index) = pending.pop() {
            if !affected.insert(index) {
                continue;
            }
            if let Block::Tool(call) = &self.blocks[index]
                && let Some(children) = self.tool_dependents.get(&call.id)
            {
                pending.extend(children.iter().copied());
            }
        }
        let mut resolved = HashMap::new();
        let mut changed = BTreeSet::new();
        for index in affected {
            let owner = self
                .compose_root(index, &mut resolved)
                .filter(|&root| root != index);
            let previous = self.tool_owners.get(&index).copied();
            if owner == previous {
                continue;
            }
            changed.insert(index);
            if let Some(previous) = previous {
                self.tool_owners.remove(&index);
                if let Some(children) = self.grouped_tools.get_mut(&previous) {
                    if let Ok(position) = children.binary_search(&index) {
                        children.remove(position);
                    }
                    if children.is_empty() {
                        self.grouped_tools.remove(&previous);
                    }
                }
                changed.insert(previous);
            }
            if let Some(owner) = owner {
                // Child creation can precede its ACP parent patch and implicitly
                // fold the previous card. Restore the running group's default
                // expansion, but never override an explicit user choice.
                if let Block::Tool(call) = &mut self.blocks[owner]
                    && call.running()
                    && !call.expansion_explicit
                {
                    call.expanded = true;
                }
                self.tool_owners.insert(index, owner);
                let children = self.grouped_tools.entry(owner).or_default();
                if let Err(position) = children.binary_search(&index) {
                    children.insert(position, index);
                }
                changed.insert(owner);
            }
        }
        if let Some(focus) = self.transcript_focus_index
            && let Some(&owner) = self.tool_owners.get(&focus)
            && changed.contains(&focus)
            && let Ok(position) = self.grouped_tools[&owner].binary_search(&focus)
            && let Block::Tool(call) = &mut self.blocks[owner]
        {
            call.child_page = position / 32;
            // A collapsed group (or its script view) cannot display the focused
            // child. Keep keyboard actions on the visible owner instead.
            if !call.expanded || call.compose_view != ComposeView::Output {
                let id = call.id.clone();
                self.focus_call_by_id(id);
            }
        }
        if !changed.is_empty() {
            self.clear_transcript_interaction();
        }
        for index in changed {
            self.mark_block_dirty(index);
        }
    }

    fn has_background_ancestor(&self, index: usize) -> bool {
        let mut cursor = index;
        let mut visited = HashSet::new();
        while visited.insert(cursor) {
            let Block::Tool(call) = &self.blocks[cursor] else {
                break;
            };
            if call.backgrounded {
                return true;
            }
            let Some(parent) = call
                .parent_id
                .as_ref()
                .and_then(|id| self.tool_indices.get(id))
            else {
                break;
            };
            cursor = *parent;
        }
        false
    }

    pub(super) fn has_grouped_tools(&self, id: &str) -> bool {
        self.call_index(id)
            .is_some_and(|index| self.grouped_tools.contains_key(&index))
    }

    pub(super) fn child_window(&self, owner: usize) -> (&[usize], usize, usize) {
        const PAGE: usize = 32;
        let Some(children) = self.grouped_tools.get(&owner) else {
            return (&[], 0, 0);
        };
        let Block::Tool(call) = &self.blocks[owner] else {
            return (&[], 0, 0);
        };
        let start = call.child_page.min((children.len() - 1) / PAGE) * PAGE;
        (
            &children[start..(start + PAGE).min(children.len())],
            start,
            children.len(),
        )
    }

    fn page_children(&mut self, forward: bool) -> bool {
        let Some(focus) = self.transcript_focus_index else {
            return false;
        };
        let owner = self.tool_owners.get(&focus).copied().unwrap_or(focus);
        let Some(children) = self.grouped_tools.get(&owner) else {
            return false;
        };
        let last = (children.len() - 1) / 32;
        let Block::Tool(call) = &mut self.blocks[owner] else {
            return false;
        };
        call.child_page = if forward {
            (call.child_page + 1).min(last)
        } else {
            call.child_page.saturating_sub(1)
        };
        call.expanded = true;
        call.compose_view = ComposeView::Output;
        call.expansion_explicit = true;
        let id = call.id.clone();
        self.focus_call_by_id(id);
        self.mark_block_dirty(owner);
        self.clear_transcript_interaction();
        true
    }

    fn close_thought(&mut self) {
        let at = self.observed_at();
        if let Some(Block::Thought {
            started,
            millis,
            closed,
            ..
        }) = self.blocks.last_mut()
            && !*closed
        {
            *millis = observed_duration(*started, at);
            *closed = true;
            let index = self.blocks.len() - 1;
            self.mark_block_dirty(index);
            self.reclassify_dynamic(index);
        }
    }

    /// Switches the visible client state to a fresh persisted session. Editor
    /// history and diagnostics remain useful, while transcript-derived state
    /// starts empty.
    pub fn start_session(&mut self, session_id: String) {
        self.begin_session(SessionPresentation::Welcome);
        self.finish_session_setup(session_id);
    }

    pub(super) fn finish_session_setup(&mut self, session_id: String) {
        self.session_id = Some(session_id);
        self.session_setup = None;
    }

    /// Resets the view for an authoritative forked session replay while
    /// preserving recoverable drafts (including any parked branch draft) and
    /// active composer attachments referenced by the surviving draft.
    pub fn reset_for_fork(&mut self, session_id: String) {
        let mut drafts: VecDeque<PendingPrompt> = self
            .pending_prompts
            .drain(..)
            .filter(|pending| pending.status.is_draft())
            .collect();
        if let Some(checkout) = self.pending_fork_checkout.take()
            && (!checkout.parked_draft.trim().is_empty() || !checkout.parked_attachments.is_empty())
        {
            let mut suffix = 1usize;
            let id = loop {
                let candidate =
                    super::wire::RequestId::from(format!("parked-branch-draft-{suffix}"));
                if drafts.iter().all(|draft| draft.id != candidate) {
                    break candidate;
                }
                suffix += 1;
            };
            drafts.push_back(PendingPrompt {
                id,
                prompt: SubmittedPrompt {
                    text: checkout.parked_draft,
                    attachments: checkout.parked_attachments,
                },
                delivery: None,
                status: PendingPromptStatus::Draft,
            });
        }
        let editor_text = self.editor.text().to_owned();
        let composer_attachments: Vec<Attachment> = self
            .attachments
            .drain(..)
            .filter(|attachment| editor_text.contains(&attachment.placeholder))
            .collect();
        self.begin_session(SessionPresentation::Conversation);
        self.finish_session_setup(session_id);
        self.session_dialog = None;
        for draft in &drafts {
            self.reserve_attachment_numbers(&draft.prompt.attachments);
            self.retain_attachment_files(&draft.prompt.attachments);
        }
        if !composer_attachments.is_empty() {
            self.reserve_attachment_numbers(&composer_attachments);
            self.retain_attachment_files(&composer_attachments);
            self.restore_attachments(composer_attachments);
        }
        self.next_attachment = self.next_attachment.max(self.submitted_attachment);
        self.pending_prompts = drafts;
    }

    /// Re-applies attachment numbering watermarks after replaying a forked
    /// transcript so subsequent composer attachments never collide with
    /// inherited `[Image #N]` or `[Audio #N]` labels or retained drafts.
    pub fn sync_fork_attachment_watermarks(&mut self) {
        let max_draft = self
            .pending_prompts
            .iter()
            .filter(|pending| pending.status.is_draft())
            .flat_map(|pending| pending.prompt.attachments.iter())
            .chain(self.attachments.iter())
            .filter_map(attachment_number)
            .max();
        if let Some(number) = max_draft {
            self.submitted_attachment = self.submitted_attachment.max(number);
        }
        self.next_attachment = self.next_attachment.max(self.submitted_attachment);
    }

    /// Reset the view before ACP assigns the replacement session an ID.
    pub fn begin_session(&mut self, presentation: SessionPresentation) {
        self.session_setup = Some(SessionSetup::Loading);
        self.session_presentation = presentation;
        self.notices.clear();
        self.elicitations.clear();
        self.model_switch = None;
        self.selected_prompt = None;
        self.queue_focused = false;
        self.queue_handoff = false;
        self.session_catalog_pending = false;
        self.session_id = None;
        self.live_session_title = None;
        self.fork_point_dialog = None;
        self.pending_fork_checkout = None;
        self.session_cursors.clear();
        self.session_cursor_indices.clear();
        self.file_picker = None;
        self.available_commands.clear();
        self.command_completion_selected = 0;
        self.command_completion_query = None;
        self.command_completion_dismissed = None;
        self.blocks.clear();
        self.tool_indices.clear();
        self.tool_dependents.clear();
        self.tool_owners.clear();
        self.grouped_tools.clear();
        self.transcript_cache.clear();
        self.transcript_revisions.clear();
        self.transcript_dirty.clear();
        self.transcript_dynamic.clear();
        self.transcript_thoughts.clear();
        self.transcript_prefixes.clear();
        self.transcript_prefixes.push(0);
        self.transcript_cache_width = 0;
        self.cached_transcript_rows = 0;
        self.resident_transcript_blocks.clear();
        self.eviction_pinned_floor = None;
        self.rewrap_cached_lines = 0;
        self.rewrap_cached_bytes = 0;
        self.retained_image_source_bytes = 0;
        self.image_source_limit_noticed = false;
        self.attachment_cache.clear();
        self.transcript_focus_index = None;
        self.clear_attachments();
        self.latest_agent_source.clear();
        self.phase = Phase::Idle;
        self.turn_started = None;
        self.prompt_started = None;
        self.prompt_seen = false;
        self.message_blocks.clear();
        self.pending_prompts.clear();
        self.compacting = false;
        self.usage = None;
        self.show_logs = false;
        self.scroll = usize::MAX;
        self.follow = true;
        self.focused_call_id = None;
        self.child_focus = None;
        self.session_messages.clear();
        self.child_sessions.clear();
        self.child_views.clear();
        self.agents_selected = None;
        self.agents_keyboard_focus = false;
        self.child_back_area = Rect::default();
        self.agents_auto_opened = false;
        self.cost = None;
        self.agent_costs.clear();
        self.agents.clear();
        self.agent_versions.clear();
        self.cleaned_agent_ids.clear();
        self.cleaned_agent_ancestors.clear();
        self.agents_scroll = 0;
        self.agents_viewport = 0;
        self.agents_area = Rect::default();
        self.viewport = 0;
        self.total_lines = 0;
        self.transcript_top = 0;
        self.transcript_left = 0;
        self.transcript_width = 0;
        self.transcript_bar = Rect::default();
        self.scrollbar_grab = None;
        self.row_calls.clear();
        self.row_links.clear();
        self.row_code.clear();
        self.selection = None;
        self.press = None;
    }

    /// Folds a tool call's raw output open or shut. Completed compose calls
    /// cycle through their output and source views before folding closed.
    pub fn toggle_output(&mut self, id: &str) {
        if let Some(call) = self.call_mut(id) {
            if call.is_compose() && !call.running() {
                match (call.expanded, call.compose_view) {
                    (false, _) => {
                        call.expanded = true;
                        call.compose_view = ComposeView::Output;
                    }
                    (true, ComposeView::Output) => call.compose_view = ComposeView::Script,
                    (true, ComposeView::Script) => call.expanded = false,
                }
            } else {
                call.expanded = !call.expanded;
            }
            call.expansion_explicit = true;
        }
        if let Some(index) = self.call_index(id) {
            self.mark_block_dirty(index);
        }
    }

    /// Folds the most recent tool call, for keyboard use.
    pub fn toggle_last_output(&mut self) {
        if let Some(id) = self.blocks.iter().rev().find_map(|block| match block {
            Block::Tool(call) => Some(call.id.clone()),
            _ => None,
        }) {
            self.toggle_output(&id);
        }
    }

    pub fn note(&mut self, text: impl Into<String>) {
        self.push_block(Block::Notice(text.into()));
    }

    fn retire_active_agents_at(&mut self, now_unix_ms: u64) {
        for row in self.agents.values_mut() {
            if matches!(
                row.status,
                SubagentStatus::Starting | SubagentStatus::Working
            ) {
                row.status = SubagentStatus::Removed;
                row.activity.clear_transient();
                row.outcome = Some(GenerationOutcome::Failed);
                row.generation_finished_at_unix_ms
                    .get_or_insert(now_unix_ms);
                self.agent_versions.insert(
                    row.id.clone(),
                    (row.generation, agent_status_rank(SubagentStatus::Removed)),
                );
            }
        }
        self.clamp_agents_scroll();
    }

    pub fn scroll_by(&mut self, lines: isize) {
        self.press = None;
        let top = self.total_lines.saturating_sub(self.viewport);
        let current = self.scroll.min(top);
        self.scroll = current.saturating_add_signed(lines).min(top);
        self.follow = self.scroll >= top;
    }

    fn scroll_to_top(&mut self) {
        self.press = None;
        self.follow = false;
        self.scroll = 0;
    }

    pub fn scroll_to_bottom(&mut self) {
        self.press = None;
        self.follow = true;
        self.scroll = usize::MAX;
    }

    pub fn attach(
        &mut self,
        path: PathBuf,
        mime_type: &'static str,
        kind: AttachmentKind,
        size: u64,
    ) {
        self.attach_attachment(Attachment {
            path,
            placeholder: String::new(),
            mime_type,
            kind,
            size,
            temporary: None,
            inline_data: None,
        });
    }

    pub(super) fn attach_attachment(&mut self, mut attachment: Attachment) {
        self.queue_handoff = false;
        self.file_picker = None;
        self.prune_attachments();
        let Some(number) = self.next_attachment.checked_add(1) else {
            self.toast("attachment numbering exhausted — start a new session");
            return;
        };
        self.next_attachment = number;
        let label = match attachment.kind {
            AttachmentKind::Image => "Image",
            AttachmentKind::Audio => "Audio",
        };
        let placeholder = format!("[{label} #{}]", self.next_attachment);
        let cursor = self.editor.cursor();
        let before = self.editor.text()[..cursor].chars().next_back();
        let after = self.editor.text()[cursor..].chars().next();
        if before.is_some_and(|character| !character.is_whitespace()) {
            self.editor.insert_char(' ');
        }
        self.editor.insert_str(&placeholder);
        if attachment.temporary.is_none() {
            if after.is_none_or(|character| !character.is_whitespace()) {
                self.editor.insert_char(' ');
            } else {
                self.editor.move_right();
            }
        }
        attachment.placeholder = placeholder;
        self.attachments.push(attachment);
        self.toast(format!("attached {label} #{}", self.next_attachment));
    }

    pub fn clear_attachments(&mut self) {
        self.attachments.clear();
        self.retained_attachment_files.clear();
        self.next_attachment = 0;
        self.submitted_attachment = 0;
    }

    fn reserve_attachment_numbers(&mut self, attachments: &[Attachment]) {
        if let Some(number) = attachments.iter().filter_map(attachment_number).max() {
            self.submitted_attachment = self.submitted_attachment.max(number);
        }
    }

    fn retain_attachment_files(&mut self, accepted: &[Attachment]) {
        self.retained_attachment_files.extend(
            accepted
                .iter()
                .filter_map(|attachment| attachment.temporary.clone()),
        );
    }

    pub fn restore_attachments(&mut self, attachments: Vec<Attachment>) {
        self.next_attachment = self.submitted_attachment.max(
            attachments
                .iter()
                .filter_map(attachment_number)
                .max()
                .unwrap_or(0),
        );
        self.attachments = attachments;
    }

    pub fn prune_attachments(&mut self) {
        let prompt = self.editor.text();
        self.attachments
            .retain(|attachment| prompt.contains(&attachment.placeholder));
        self.next_attachment = self.submitted_attachment.max(
            self.attachments
                .iter()
                .filter_map(attachment_number)
                .max()
                .unwrap_or(0),
        );
    }

    fn delete_with_attachments(&mut self, backwards: bool, delete: fn(&mut Editor)) {
        if self.attachments.is_empty() && self.pending_clipboard.is_empty() {
            delete(&mut self.editor);
            return;
        }
        let old_text = self.editor.text().to_owned();
        let old_cursor = self.editor.cursor();
        delete(&mut self.editor);
        let removed = old_text.len().saturating_sub(self.editor.text().len());
        if removed == 0 {
            return;
        }
        let deleted = if backwards {
            old_cursor - removed..old_cursor
        } else {
            old_cursor..old_cursor + removed
        };
        let mut expanded = deleted.clone();
        for placeholder in self
            .attachments
            .iter()
            .map(|a| &a.placeholder)
            .chain(&self.pending_clipboard)
        {
            for (start, placeholder) in old_text.match_indices(placeholder) {
                let end = start + placeholder.len();
                let deleted_separator = backwards
                    && end == deleted.start
                    && old_text.as_bytes().get(end) == Some(&b' ')
                    && deleted.end == end + 1;
                if start < deleted.end && deleted.start < end || deleted_separator {
                    expanded.start = expanded.start.min(start);
                    expanded.end = expanded.end.max(end);
                }
            }
        }
        if expanded == deleted {
            self.prune_attachments();
            return;
        }
        if old_text.as_bytes().get(expanded.end) == Some(&b' ')
            && (expanded.start == 0
                || old_text[..expanded.start]
                    .chars()
                    .next_back()
                    .is_some_and(char::is_whitespace))
        {
            expanded.end += 1;
        }
        let remaining_end = deleted.start + expanded.end - deleted.end;
        self.editor.replace_range(expanded.start..remaining_end, "");
        self.prune_attachments();
    }

    /// Inserts pasted text into the prompt.
    ///
    /// A paste never sends: the newlines in it are part of the text. Multi-line
    /// pastes say so, because the prompt box shows only its last rows and the
    /// rest is easy to miss.
    pub fn session_rename_active(&self) -> bool {
        self.session_dialog
            .as_ref()
            .is_some_and(|dialog| dialog.rename.is_some())
    }

    pub(super) fn move_out_of_pending_clipboard(&mut self) {
        let cursor = self.editor.cursor();
        for placeholder in &self.pending_clipboard {
            if let Some(start) = self.editor.text().find(placeholder)
                && start < cursor
                && cursor < start + placeholder.len()
            {
                self.editor.set_cursor(start + placeholder.len());
                break;
            }
        }
    }

    pub(super) fn cancel_clipboard_placeholders(&mut self) {
        for placeholder in self.pending_clipboard.drain(..) {
            while let Some(start) = self.editor.text().find(&placeholder) {
                let end = start + placeholder.len();
                let cursor = self.editor.cursor();
                self.editor.replace_range(start..end, "");
                self.editor.set_cursor(if cursor >= end {
                    cursor - placeholder.len()
                } else {
                    cursor.min(start)
                });
            }
        }
    }

    pub(super) fn clipboard_route(&self) -> ClipboardRoute {
        if let Some(pending) = self.elicitations.front() {
            return if pending.reply.is_closed() {
                ClipboardRoute::Blocked(self.clipboard_route_epoch)
            } else if let Some(target) = pending.form.clipboard_target() {
                ClipboardRoute::Elicitation {
                    epoch: self.clipboard_route_epoch,
                    target,
                }
            } else {
                ClipboardRoute::Blocked(self.clipboard_route_epoch)
            };
        }
        if self.child_focus.is_some()
            || self.model_switch.is_some()
            || self.model_dialog.is_some()
            || self.effort_dialog.is_some()
            || self.fork_point_dialog.is_some()
            || (self.session_dialog.is_some() && !self.session_rename_active())
            || (self.queue_focused && !self.session_rename_active())
        {
            ClipboardRoute::Blocked(self.clipboard_route_epoch)
        } else if self.session_rename_active() {
            ClipboardRoute::Rename(self.clipboard_route_epoch)
        } else {
            ClipboardRoute::Composer(self.clipboard_route_epoch)
        }
    }

    pub(super) fn finish_clipboard_route_event(&mut self, before: &ClipboardRoute) {
        if std::mem::discriminant(before) != std::mem::discriminant(&self.clipboard_route()) {
            self.clipboard_route_epoch = self.clipboard_route_epoch.wrapping_add(1);
        }
    }

    pub fn paste(&mut self, text: &str) {
        if let Some(pending) = self.elicitations.front_mut() {
            self.clipboard_route_epoch = self.clipboard_route_epoch.wrapping_add(1);
            pending.form.paste(text);
            return;
        }
        if self.child_focus.is_some() {
            self.paste_child(text);
            return;
        }
        if self.model_switch.is_some() || self.fork_point_dialog.is_some() {
            return;
        }
        // An explicit bracketed paste is not part of the unbracketed key-burst heuristic.
        self.last_key = None;
        if let Some(rename) = self
            .session_dialog
            .as_mut()
            .and_then(|dialog| dialog.rename.as_mut())
        {
            if let SessionRename::Editing(input) = rename {
                let remaining = 100_usize.saturating_sub(input.chars().count());
                input.extend(
                    text.chars()
                        .filter(|character| {
                            kit_core::session::is_safe_display_name_character(*character)
                        })
                        .take(remaining),
                );
            }
            return;
        }
        self.file_picker = None;
        self.queue_handoff = false;
        self.editor.insert_str(text);
        self.sync_command_completion();
        let lines = text.lines().count();
        if lines > 1 {
            self.toast(format!("pasted {lines} lines"));
        }
    }

    pub fn set_model_choices(&mut self, choices: Vec<ModelChoice>) {
        self.model_choices = choices;
    }

    pub fn set_catalog_providers(&mut self, providers: Option<Vec<String>>) {
        self.catalog_providers = providers;
    }

    pub fn set_effort(&mut self, current: String, choices: Vec<EffortChoice>) {
        self.reasoning_effort = current;
        self.effort_choices = choices;
    }

    /// Distinct signed-in providers in catalog order, including any whose
    /// model discovery came back empty.
    fn model_providers(&self) -> Vec<&str> {
        let mut providers = self
            .catalog_providers
            .iter()
            .flatten()
            .map(String::as_str)
            .collect::<Vec<_>>();
        for choice in &self.model_choices {
            if !providers.contains(&choice.provider.as_str()) {
                providers.push(&choice.provider);
            }
        }
        providers
    }

    fn provider_models<'a>(&'a self, provider: &'a str) -> impl Iterator<Item = &'a ModelChoice> {
        self.model_choices
            .iter()
            .filter(move |choice| choice.provider == provider)
    }

    /// Signed-in providers followed by advertised sign-in methods for the
    /// rest. Sign-in rows need the agent's catalog to know who is signed in.
    fn provider_rows(&self) -> (Vec<ProviderRow<'_>>, Vec<ProviderRow<'_>>) {
        let active = self.model_providers();
        let signed_out = if self.catalog_providers.is_some() {
            self.auth_methods
                .iter()
                .filter_map(|method| {
                    let name = method
                        .meta
                        .as_ref()?
                        .get(kit_core::protocols::acp::AUTH_PROVIDER_META)?
                        .as_str()?;
                    (!active.contains(&name)).then_some(ProviderRow {
                        name,
                        login: Some(method),
                    })
                })
                .collect()
        } else {
            Vec::new()
        };
        let active = active
            .into_iter()
            .map(|name| ProviderRow { name, login: None })
            .collect();
        (active, signed_out)
    }

    /// Providers matching the search on the provider page, with signed-out
    /// providers after the active ones; empty on the model page.
    pub fn selected_model_providers(&self) -> Vec<ProviderRow<'_>> {
        match &self.model_dialog {
            Some(dialog) if dialog.provider.is_none() => {
                let (active, signed_out) = self.provider_rows();
                let mut rows = rank_by_name(active, &dialog.query, |row| row.name);
                rows.extend(rank_by_name(signed_out, &dialog.query, |row| row.name));
                rows
            }
            _ => Vec::new(),
        }
    }

    /// Reopens the model page of a provider signed in from the picker, once the
    /// refreshed catalog lists it.
    pub fn finish_provider_login(&mut self) {
        let Some(login) = self.provider_login.take() else {
            return;
        };
        if self.working() || !self.model_providers().contains(&login.provider.as_str()) {
            return;
        }
        self.open_model_dialog();
        self.open_model_provider(login.provider);
        if let Some(dialog) = &mut self.model_dialog {
            dialog.save_defaults = login.save_defaults;
        }
    }

    /// Models of the chosen provider matching the search; empty on the provider page.
    pub fn selected_model_choices(&self) -> Vec<&ModelChoice> {
        let Some(dialog) = &self.model_dialog else {
            return Vec::new();
        };
        let Some(provider) = &dialog.provider else {
            return Vec::new();
        };
        rank_by_name(
            self.provider_models(provider).collect(),
            &dialog.query,
            |choice| &choice.model,
        )
    }

    fn model_dialog_len(&self) -> usize {
        match &self.model_dialog {
            Some(dialog) if dialog.provider.is_some() => self.selected_model_choices().len(),
            _ => self.selected_model_providers().len(),
        }
    }

    fn open_model_dialog(&mut self) {
        let selected = self
            .model_providers()
            .iter()
            .position(|provider| *provider == self.provider)
            .unwrap_or(0);
        self.model_dialog = Some(ModelDialog {
            query: String::new(),
            selected,
            save_defaults: false,
            provider: None,
        });
    }

    fn open_model_provider(&mut self, provider: String) {
        let selected = if provider == self.provider {
            self.provider_models(&provider)
                .position(|choice| choice.model == self.model)
                .unwrap_or(0)
        } else {
            0
        };
        if let Some(dialog) = &mut self.model_dialog {
            dialog.query.clear();
            dialog.selected = selected;
            dialog.provider = Some(provider);
        }
    }

    fn close_model_provider(&mut self) {
        let Some(provider) = self
            .model_dialog
            .as_mut()
            .and_then(|dialog| dialog.provider.take())
        else {
            return;
        };
        let selected = self
            .model_providers()
            .iter()
            .position(|candidate| *candidate == provider)
            .unwrap_or(0);
        if let Some(dialog) = &mut self.model_dialog {
            dialog.query.clear();
            dialog.selected = selected;
        }
    }

    fn closest_model(&self, query: &str) -> Option<ModelChoice> {
        let prepared = PreparedModelQuery::new(query)?;
        let mut scratch = ModelScoreScratch::default();
        self.model_choices
            .iter()
            .enumerate()
            .filter_map(|(index, choice)| {
                prepared
                    .score(&choice.model, &choice.provider, &mut scratch)
                    .map(|score| (score, index, choice))
            })
            .min_by_key(|(score, index, _)| (*score, *index))
            .map(|(_, _, choice)| choice.clone())
    }

    fn handle_model_key(&mut self, key: KeyEvent) -> Action {
        match key.code {
            KeyCode::Esc => {
                if self
                    .model_dialog
                    .as_ref()
                    .is_some_and(|dialog| dialog.provider.is_some())
                {
                    self.close_model_provider();
                } else {
                    self.model_dialog = None;
                }
            }
            KeyCode::Tab => {
                if let Some(dialog) = &mut self.model_dialog {
                    dialog.save_defaults = !dialog.save_defaults;
                }
            }
            KeyCode::Up => {
                if let Some(dialog) = &mut self.model_dialog {
                    dialog.selected = dialog.selected.saturating_sub(1);
                }
            }
            KeyCode::Down => {
                let count = self.model_dialog_len();
                if let Some(dialog) = &mut self.model_dialog {
                    dialog.selected = (dialog.selected + 1).min(count.saturating_sub(1));
                }
            }
            KeyCode::Backspace => {
                if let Some(dialog) = &mut self.model_dialog {
                    dialog.query.pop();
                    dialog.selected = 0;
                }
            }
            KeyCode::Enter => {
                let selected = self.model_dialog.as_ref().map_or(0, |value| value.selected);
                if self
                    .model_dialog
                    .as_ref()
                    .is_some_and(|dialog| dialog.provider.is_none())
                {
                    let row = self
                        .selected_model_providers()
                        .get(selected)
                        .map(|row| (row.name.to_owned(), row.login.cloned()));
                    match row {
                        Some((provider, Some(method))) => {
                            if self.model_switch.is_some() || self.working() {
                                self.toast("sign in after the current turn finishes");
                                return Action::None;
                            }
                            let save_defaults = self
                                .model_dialog
                                .take()
                                .is_some_and(|dialog| dialog.save_defaults);
                            self.provider_login = Some(ProviderLogin {
                                provider,
                                save_defaults,
                            });
                            return Action::Login(method);
                        }
                        Some((provider, None)) => self.open_model_provider(provider),
                        None => {}
                    }
                    return Action::None;
                }
                let choice = self
                    .selected_model_choices()
                    .get(self.model_dialog.as_ref().map_or(0, |value| value.selected))
                    .cloned()
                    .cloned();
                let save_defaults = self
                    .model_dialog
                    .as_ref()
                    .is_some_and(|value| value.save_defaults);
                if let Some(choice) = choice {
                    self.model_dialog = None;
                    return Action::SelectModel {
                        choice,
                        save_defaults,
                    };
                }
            }
            KeyCode::Char(character) if !key.modifiers.contains(KeyModifiers::CONTROL) => {
                if let Some(dialog) = &mut self.model_dialog {
                    dialog.query.push(character);
                    dialog.selected = 0;
                }
            }
            _ => {}
        }
        Action::None
    }

    fn handle_effort_key(&mut self, key: KeyEvent) -> Action {
        match key.code {
            KeyCode::Esc => self.effort_dialog = None,
            KeyCode::Tab => {
                if let Some(dialog) = &mut self.effort_dialog {
                    dialog.save_defaults = !dialog.save_defaults;
                }
            }
            KeyCode::Up => {
                if let Some(dialog) = &mut self.effort_dialog {
                    dialog.selected = dialog.selected.saturating_sub(1);
                }
            }
            KeyCode::Down => {
                if let Some(dialog) = &mut self.effort_dialog {
                    dialog.selected =
                        (dialog.selected + 1).min(self.effort_choices.len().saturating_sub(1));
                }
            }
            KeyCode::Enter => {
                let selected = self
                    .effort_dialog
                    .as_ref()
                    .map_or(0, |dialog| dialog.selected);
                let save_defaults = self
                    .effort_dialog
                    .as_ref()
                    .is_some_and(|dialog| dialog.save_defaults);
                if let Some(choice) = self.effort_choices.get(selected) {
                    let effort = choice.id.clone();
                    self.effort_dialog = None;
                    return Action::SelectEffort {
                        effort,
                        save_defaults,
                    };
                }
            }
            _ => {}
        }
        Action::None
    }

    fn handle_session_key(&mut self, key: KeyEvent, pasted: bool) -> Action {
        let Some(dialog) = &mut self.session_dialog else {
            return Action::None;
        };

        if let Some(rename) = &mut dialog.rename {
            match rename {
                SessionRename::Saving | SessionRename::Clearing { .. } => {}
                SessionRename::ConfirmClear => match key.code {
                    KeyCode::Enter if pasted => {}
                    KeyCode::Esc => {
                        dialog.rename = Some(SessionRename::Editing(String::new()));
                    }
                    KeyCode::Enter => {
                        if let Some(entry) = self.session_choices.get(dialog.selected) {
                            dialog.rename = Some(SessionRename::Clearing {
                                previous_title: entry.title.clone(),
                            });
                            return Action::RenameSession {
                                session_id: entry.id.clone(),
                                display_name: None,
                            };
                        }
                    }
                    _ => {}
                },
                SessionRename::Editing(input) => match key.code {
                    KeyCode::Enter if pasted => {}
                    KeyCode::Esc => dialog.rename = None,
                    KeyCode::Backspace => {
                        if let Some((index, _)) = input.grapheme_indices(true).next_back() {
                            input.truncate(index);
                        }
                    }
                    KeyCode::Enter if input.trim().is_empty() => {
                        dialog.rename = Some(SessionRename::ConfirmClear);
                    }
                    KeyCode::Enter => {
                        let selected = dialog.selected;
                        let display_name = input.clone();
                        dialog.rename = Some(SessionRename::Saving);
                        if let Some(entry) = self.session_choices.get(selected) {
                            return Action::RenameSession {
                                session_id: entry.id.clone(),
                                display_name: Some(display_name),
                            };
                        }
                    }
                    KeyCode::Char(character)
                        if !key.modifiers.contains(KeyModifiers::CONTROL)
                            && kit_core::session::is_safe_display_name_character(character)
                            && input.chars().count() < 100 =>
                    {
                        input.push(character);
                    }
                    _ => {}
                },
            }
            return Action::None;
        }

        match key.code {
            KeyCode::Esc => self.session_dialog = None,
            KeyCode::Up => dialog.selected = dialog.selected.saturating_sub(1),
            KeyCode::Down => {
                dialog.selected =
                    (dialog.selected + 1).min(self.session_choices.len().saturating_sub(1));
            }
            KeyCode::Char('f' | 'F')
                if self.can_fork
                    && !self.session_picker_fork_on_enter
                    && !key.modifiers.intersects(
                        KeyModifiers::CONTROL | KeyModifiers::ALT | KeyModifiers::SUPER,
                    ) =>
            {
                let selected = dialog.selected;
                if self.working() || self.has_unsettled_prompts() {
                    self.toast("wait for the current turn to settle before forking");
                    return Action::None;
                }
                if let Some(entry) = self.session_choices.get(selected) {
                    let id = entry.id.clone();
                    self.session_dialog = None;
                    return Action::Fork {
                        session_id: Some(id),
                        cursor_id: None,
                        prompt: None,
                        command_draft: None,
                    };
                }
            }
            KeyCode::Char('r' | 'R') => {
                dialog.rename = Some(SessionRename::Editing(String::new()));
            }
            KeyCode::Enter => {
                if let Some(entry) = self.session_choices.get(dialog.selected) {
                    let id = entry.id.clone();
                    self.session_dialog = None;
                    if self.session_picker_fork_on_enter {
                        return Action::Fork {
                            session_id: Some(id),
                            cursor_id: None,
                            prompt: None,
                            command_draft: None,
                        };
                    }
                    return Action::Resume(id);
                }
            }
            _ => {}
        }
        Action::None
    }

    fn apply_cursor_update(
        &mut self,
        cursor_id: String,
        anchor: Option<ForkCursorAnchor>,
        forkable: Option<bool>,
    ) {
        if let Some(&index) = self.session_cursor_indices.get(&cursor_id) {
            if let Some(entry) = self.session_cursors.get_mut(index)
                && let Some(forkable) = forkable
            {
                entry.forkable = forkable;
            }
        } else if let Some(anchor) = anchor {
            let index = self.session_cursors.len();
            self.session_cursors.push(SessionCursor {
                cursor_id: cursor_id.clone(),
                anchor,
                forkable: forkable.unwrap_or(false),
            });
            self.session_cursor_indices.insert(cursor_id.clone(), index);
        }

        if forkable == Some(false)
            && self
                .pending_fork_checkout
                .as_ref()
                .is_some_and(|pending| pending.cursor_id == cursor_id && !pending.revoked)
        {
            let unmodified = self.pending_fork_checkout.as_ref().is_some_and(|pending| {
                self.editor.text() == pending.initial_prompt
                    && self.attachments == pending.initial_attachments
            });
            if unmodified {
                if let Some(pending) = self.pending_fork_checkout.take() {
                    self.editor.clear();
                    self.editor.insert_str(&pending.parked_draft);
                    self.restore_attachments(pending.parked_attachments);
                }
                self.clipboard_route_epoch = self.clipboard_route_epoch.wrapping_add(1);
                self.sync_command_completion();
                self.toast("selected branch point is no longer available");
            } else if let Some(pending) = self.pending_fork_checkout.as_mut() {
                pending.revoked = true;
                self.toast(
                    "selected branch point is no longer available; press Esc to restore your draft",
                );
            }
        }

        if let Some(dialog) = self.fork_point_dialog.clone() {
            let candidates = self.fork_point_candidates(&dialog);
            if let Some(active) = self.fork_point_dialog.as_mut() {
                if let Some(target_id) = active.selected_cursor_id.as_deref() {
                    if let Some(new_index) = candidates
                        .iter()
                        .position(|candidate| candidate.cursor_id == target_id)
                    {
                        active.selected = new_index;
                    } else {
                        // Selected cursor itself disappeared; require an explicit new choice.
                        active.selected_cursor_id = None;
                        active.selected = active.selected.min(candidates.len().saturating_sub(1));
                    }
                } else {
                    active.selected = active.selected.min(candidates.len().saturating_sub(1));
                }
            }
        }
    }

    fn collapse_preview(text: &str) -> String {
        let mut out = String::new();
        for word in text.split_whitespace() {
            if !out.is_empty() {
                out.push(' ');
            }
            out.push_str(word);
            if out.chars().count() >= 160 {
                break;
            }
        }
        out
    }

    fn resolve_fork_point_candidate(&self, cursor: &SessionCursor) -> Option<ForkPointCandidate> {
        if !cursor.forkable {
            return None;
        }
        match &cursor.anchor {
            ForkCursorAnchor::BeforeUserMessage(id) => {
                let &index = self.message_blocks.get(id)?;
                let Block::User(user) = self.blocks.get(index)? else {
                    return None;
                };
                let preview = Self::collapse_preview(&user.text);
                let (preview, search_text) = if preview.is_empty() {
                    let fallback = if user.images.is_empty() {
                        "(empty prompt)".into()
                    } else {
                        format!(
                            "[{} {}]",
                            user.images.len(),
                            if user.images.len() == 1 {
                                "attachment"
                            } else {
                                "attachments"
                            }
                        )
                    };
                    (fallback.clone(), fallback)
                } else {
                    (preview, user.text.clone())
                };
                Some(ForkPointCandidate {
                    cursor_id: cursor.cursor_id.clone(),
                    anchor: cursor.anchor.clone(),
                    role: "prompt",
                    glyph: "›",
                    preview,
                    search_text,
                    is_failed_tool: false,
                })
            }
            ForkCursorAnchor::AfterAgentMessage(id) => {
                let &index = self.message_blocks.get(id)?;
                let (raw_preview, full_text) = match self.blocks.get(index)? {
                    Block::Agent(text) => (Self::collapse_preview(text), text.clone()),
                    Block::AgentParts(parts) => {
                        let mut combined = String::new();
                        for part in parts {
                            if let AgentPart::Text(text) = part {
                                if !combined.is_empty() {
                                    combined.push(' ');
                                }
                                combined.push_str(text);
                            }
                        }
                        let preview = Self::collapse_preview(&combined);
                        if preview.is_empty()
                            && parts.iter().any(|part| matches!(part, AgentPart::Image(_)))
                        {
                            ("[image]".into(), "[image]".into())
                        } else {
                            (preview, combined)
                        }
                    }
                    _ => return None,
                };
                let (preview, search_text) = if raw_preview.is_empty() {
                    ("(assistant reply)".into(), "(assistant reply)".into())
                } else {
                    (raw_preview, full_text)
                };
                Some(ForkPointCandidate {
                    cursor_id: cursor.cursor_id.clone(),
                    anchor: cursor.anchor.clone(),
                    role: "reply",
                    glyph: "·",
                    preview,
                    search_text,
                    is_failed_tool: false,
                })
            }
            ForkCursorAnchor::AfterToolCall(id) => {
                let &index = self.tool_indices.get(id)?;
                let Block::Tool(call) = self.blocks.get(index)? else {
                    return None;
                };
                let failed = call.status == ToolCallStatus::Failed;
                let title = call.display_title().to_string();
                Some(ForkPointCandidate {
                    cursor_id: cursor.cursor_id.clone(),
                    anchor: cursor.anchor.clone(),
                    role: "tool",
                    glyph: if failed { "✗" } else { "✓" },
                    preview: Self::collapse_preview(&title),
                    search_text: title,
                    is_failed_tool: failed,
                })
            }
            ForkCursorAnchor::Other => None,
        }
    }

    pub(super) fn fork_point_candidates(
        &self,
        dialog: &ForkPointDialog,
    ) -> Vec<ForkPointCandidate> {
        let query = dialog.query.trim().to_ascii_lowercase();
        self.session_cursors
            .iter()
            .filter_map(|cursor| {
                if dialog.filter == ForkPointFilter::Prompts
                    && !matches!(cursor.anchor, ForkCursorAnchor::BeforeUserMessage(_))
                {
                    return None;
                }
                let candidate = self.resolve_fork_point_candidate(cursor)?;
                if !query.is_empty()
                    && !candidate.search_text.to_ascii_lowercase().contains(&query)
                    && !candidate.role.contains(&query)
                {
                    return None;
                }
                Some(candidate)
            })
            .collect()
    }

    fn open_fork_point_dialog(&mut self, query: Option<&str>, parked_draft: Option<String>) {
        let initial_query = query.map(str::trim).unwrap_or("").to_string();
        let prompts_dialog = ForkPointDialog {
            filter: ForkPointFilter::Prompts,
            query: String::new(),
            selected: 0,
            selected_cursor_id: None,
            parked_draft: None,
        };
        let all_dialog = ForkPointDialog {
            filter: ForkPointFilter::All,
            query: String::new(),
            selected: 0,
            selected_cursor_id: None,
            parked_draft: None,
        };
        let has_prompts = !self.fork_point_candidates(&prompts_dialog).is_empty();
        let has_any = has_prompts || !self.fork_point_candidates(&all_dialog).is_empty();
        if !has_any {
            if let Some(draft) = parked_draft
                && self.editor.is_empty()
            {
                self.editor.insert_str(&draft);
            }
            self.toast("no earlier branch points are available in this session");
            return;
        }
        let filter = if has_prompts {
            ForkPointFilter::Prompts
        } else {
            ForkPointFilter::All
        };
        let mut dialog = ForkPointDialog {
            filter,
            query: initial_query,
            selected: 0,
            selected_cursor_id: None,
            parked_draft,
        };
        let candidates = self.fork_point_candidates(&dialog);
        dialog.selected = candidates.len().saturating_sub(1);
        dialog.selected_cursor_id = candidates.get(dialog.selected).map(|c| c.cursor_id.clone());
        self.file_picker = None;
        self.fork_point_dialog = Some(dialog);
    }

    fn supported_image_mime(mime: &str) -> Option<&'static str> {
        match mime {
            "image/png" => Some("image/png"),
            "image/jpeg" => Some("image/jpeg"),
            "image/gif" => Some("image/gif"),
            "image/webp" => Some("image/webp"),
            _ => None,
        }
    }

    fn line_byte_range(text: &str, target_line: usize) -> Option<(usize, usize)> {
        let mut line_index = 0;
        let mut start = 0;
        for (idx, byte) in text.bytes().enumerate() {
            if byte == b'\n' {
                if line_index == target_line {
                    return Some((start, idx));
                }
                line_index += 1;
                start = idx + 1;
            }
        }
        (line_index == target_line).then_some((start, text.len()))
    }

    fn claim_image_placeholder(
        text: &mut String,
        target_line: usize,
        cached_uri: Option<&str>,
        source_uri: Option<&str>,
        claimed: &mut std::collections::HashSet<String>,
        next_number: &mut usize,
    ) -> String {
        let find_link_with_uri = |haystack: &str, range: Range<usize>, uri: &str| {
            let mut search_from = range.start;
            while search_from < range.end
                && let Some(rel) = haystack[search_from..range.end].find("[Image #")
            {
                let start = search_from + rel;
                let digits_start = start + "[Image #".len();
                if let Some(offset) = haystack[digits_start..range.end].find(']') {
                    let bracket_end = digits_start + offset;
                    let digits = &haystack[digits_start..bracket_end];
                    if !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) {
                        let placeholder = format!("[Image #{digits}]");
                        let after_bracket = bracket_end + 1;
                        if !claimed.contains(&placeholder)
                            && haystack.as_bytes().get(after_bracket) == Some(&b'(')
                            && let Some(close_rel) =
                                haystack[after_bracket + 1..range.end].find(')')
                        {
                            let uri_slice =
                                &haystack[after_bracket + 1..after_bracket + 1 + close_rel];
                            if uri_slice == uri {
                                let link_end = after_bracket + 1 + close_rel + 1;
                                return Some((start..link_end, placeholder));
                            }
                        }
                    }
                }
                search_from = digits_start;
            }
            None
        };

        for uri in [cached_uri, source_uri].into_iter().flatten() {
            // Prefer the image's exact transcript line, then fall back to exact URI match.
            let found = Self::line_byte_range(text, target_line)
                .and_then(|(s, e)| find_link_with_uri(text, s..e, uri))
                .or_else(|| find_link_with_uri(text, 0..text.len(), uri));
            if let Some((range, placeholder)) = found {
                text.replace_range(range, &placeholder);
                claimed.insert(placeholder.clone());
                return placeholder;
            }
        }
        // Match a plain `[Image #N]` (never a Markdown link) on the image's associated
        // transcript line (covers both URI-less images and source URIs stripped by apply_message).
        if let Some((line_start, line_end)) = Self::line_byte_range(text, target_line) {
            let mut search_from = line_start;
            while search_from < line_end
                && let Some(rel) = text[search_from..line_end].find("[Image #")
            {
                let start = search_from + rel;
                let digits_start = start + "[Image #".len();
                if let Some(offset) = text[digits_start..line_end].find(']') {
                    let bracket_end = digits_start + offset;
                    let digits = &text[digits_start..bracket_end];
                    let followed_by_link = text.as_bytes().get(bracket_end + 1) == Some(&b'(');
                    if !followed_by_link
                        && !digits.is_empty()
                        && digits.bytes().all(|b| b.is_ascii_digit())
                    {
                        let placeholder = format!("[Image #{digits}]");
                        if !claimed.contains(&placeholder) {
                            claimed.insert(placeholder.clone());
                            return placeholder;
                        }
                    }
                }
                search_from = digits_start;
            }
        }

        // Could not resolve an existing associated label; allocate a fresh unused placeholder.
        loop {
            *next_number = next_number.saturating_add(1);
            let placeholder = format!("[Image #{next_number}]");
            if !claimed.contains(&placeholder) && !text.contains(&placeholder) {
                if !text.is_empty() && !text.ends_with('\n') {
                    text.push('\n');
                }
                text.push_str(&placeholder);
                claimed.insert(placeholder.clone());
                return placeholder;
            }
        }
    }

    fn restore_historical_user_prompt(
        &self,
        user: &UserMessage,
    ) -> (String, Vec<Attachment>, Option<&'static str>) {
        let mut text = user.text.clone();
        let mut claimed = std::collections::HashSet::new();
        let mut next_number = self.next_attachment.max(self.submitted_attachment);
        let mut restored = Vec::new();
        let mut unrestored_images = 0usize;
        for image in &user.images {
            let cached_uri = self.attachment_cache.image_uri(image.key);
            let placeholder = Self::claim_image_placeholder(
                &mut text,
                image.line,
                cached_uri.as_deref(),
                image.source_uri.as_deref(),
                &mut claimed,
                &mut next_number,
            );
            let Some(mime_type) = Self::supported_image_mime(&image.mime_type) else {
                unrestored_images += 1;
                continue;
            };
            if restored.len() >= 8 {
                unrestored_images += 1;
                continue;
            }
            if let Some(file) = self.attachment_cache.file(image.key) {
                let size = file.path().metadata().map(|m| m.len()).unwrap_or(0);
                restored.push(Attachment {
                    path: file.path().to_path_buf(),
                    placeholder,
                    mime_type,
                    kind: AttachmentKind::Image,
                    size,
                    temporary: Some(Arc::clone(file)),
                    inline_data: None,
                });
            } else if !image.data.is_empty() {
                restored.push(Attachment {
                    path: PathBuf::new(),
                    placeholder,
                    mime_type,
                    kind: AttachmentKind::Image,
                    size: (image.data.len() as u64 * 3) / 4,
                    temporary: None,
                    inline_data: Some(image.data.clone()),
                });
            } else {
                unrestored_images += 1;
            }
        }
        let has_audio_placeholder = text.contains("[Audio #");
        let warning = if unrestored_images > 0 && has_audio_placeholder {
            Some("some historical images and audio could not be restored; reattach before sending")
        } else if unrestored_images > 0 {
            Some("some historical images could not be restored; reattach before sending")
        } else if has_audio_placeholder {
            Some("historical audio attachments must be reattached before sending")
        } else {
            None
        };
        (text, restored, warning)
    }

    fn enter_provisional_fork_checkout(
        &mut self,
        cursor_id: String,
        anchor_preview: String,
        prompt_text: String,
        restored_attachments: Vec<Attachment>,
        parked_override: Option<String>,
        warning: Option<&'static str>,
    ) {
        let (parked_draft, parked_attachments) =
            if let Some(existing) = self.pending_fork_checkout.take() {
                (existing.parked_draft, existing.parked_attachments)
            } else {
                let draft = match parked_override {
                    Some(stashed) if self.editor.text().is_empty() => stashed,
                    _ => self.editor.text().to_string(),
                };
                (draft, std::mem::take(&mut self.attachments))
            };
        self.editor.clear();
        self.editor.insert_str(&prompt_text);
        self.restore_attachments(restored_attachments.clone());
        self.clipboard_route_epoch = self.clipboard_route_epoch.wrapping_add(1);
        self.pending_fork_checkout = Some(PendingForkCheckout {
            cursor_id,
            anchor_preview,
            initial_prompt: prompt_text,
            initial_attachments: restored_attachments,
            parked_draft,
            parked_attachments,
            revoked: false,
        });
        self.sync_command_completion();
        if let Some(warning) = warning {
            self.toast(warning);
        }
    }

    fn cancel_provisional_fork_checkout(&mut self) {
        let Some(pending) = self.pending_fork_checkout.take() else {
            return;
        };
        self.editor.clear();
        self.editor.insert_str(&pending.parked_draft);
        self.restore_attachments(pending.parked_attachments);
        self.clipboard_route_epoch = self.clipboard_route_epoch.wrapping_add(1);
        self.sync_command_completion();
        self.toast("branch cancelled");
    }

    fn handle_fork_point_key(&mut self, key: KeyEvent, pasted: bool) -> Action {
        let Some(mut dialog) = self.fork_point_dialog.clone() else {
            return Action::None;
        };
        let candidates = self.fork_point_candidates(&dialog);
        match key.code {
            KeyCode::Esc => {
                self.fork_point_dialog = None;
                if let Some(draft) = dialog.parked_draft
                    && self.editor.is_empty()
                {
                    self.editor.insert_str(&draft);
                }
                return Action::None;
            }
            KeyCode::Tab | KeyCode::BackTab => {
                dialog.filter = match dialog.filter {
                    ForkPointFilter::Prompts => ForkPointFilter::All,
                    ForkPointFilter::All => ForkPointFilter::Prompts,
                };
                let next = self.fork_point_candidates(&dialog);
                dialog.selected = next.len().saturating_sub(1);
                dialog.selected_cursor_id = next.get(dialog.selected).map(|c| c.cursor_id.clone());
                self.fork_point_dialog = Some(dialog);
                return Action::None;
            }
            KeyCode::Up => {
                dialog.selected = if dialog.selected_cursor_id.is_some() {
                    dialog.selected.saturating_sub(1)
                } else {
                    dialog.selected.min(candidates.len().saturating_sub(1))
                };
                dialog.selected_cursor_id =
                    candidates.get(dialog.selected).map(|c| c.cursor_id.clone());
                self.fork_point_dialog = Some(dialog);
                return Action::None;
            }
            KeyCode::Down => {
                dialog.selected = if dialog.selected_cursor_id.is_some() {
                    (dialog.selected + 1).min(candidates.len().saturating_sub(1))
                } else {
                    dialog.selected.min(candidates.len().saturating_sub(1))
                };
                dialog.selected_cursor_id =
                    candidates.get(dialog.selected).map(|c| c.cursor_id.clone());
                self.fork_point_dialog = Some(dialog);
                return Action::None;
            }
            KeyCode::Backspace => {
                if let Some((index, _)) = dialog.query.grapheme_indices(true).next_back() {
                    dialog.query.truncate(index);
                }
                let next = self.fork_point_candidates(&dialog);
                dialog.selected = next.len().saturating_sub(1);
                dialog.selected_cursor_id = next.get(dialog.selected).map(|c| c.cursor_id.clone());
                self.fork_point_dialog = Some(dialog);
                return Action::None;
            }
            KeyCode::Enter if pasted => {
                return Action::None;
            }
            KeyCode::Enter => {
                let Some(selected_id) = dialog.selected_cursor_id.as_deref() else {
                    self.toast(
                        "selected branch point is no longer available; choose another point",
                    );
                    return Action::None;
                };
                let Some(selected) = candidates
                    .iter()
                    .find(|candidate| candidate.cursor_id == selected_id)
                    .cloned()
                else {
                    self.toast(
                        "selected branch point is no longer available; choose another point",
                    );
                    return Action::None;
                };
                if self.working() || self.has_unsettled_prompts() {
                    self.toast("wait for the current turn to settle before branching");
                    return Action::None;
                }
                self.fork_point_dialog = None;
                match selected.anchor {
                    ForkCursorAnchor::BeforeUserMessage(ref id) => {
                        let (prompt_text, restored_attachments, warning) = self
                            .message_blocks
                            .get(id)
                            .and_then(|&idx| self.blocks.get(idx))
                            .and_then(|block| match block {
                                Block::User(user) => {
                                    Some(self.restore_historical_user_prompt(user))
                                }
                                _ => None,
                            })
                            .unwrap_or_else(|| (String::new(), Vec::new(), None));
                        self.enter_provisional_fork_checkout(
                            selected.cursor_id,
                            selected.preview,
                            prompt_text,
                            restored_attachments,
                            dialog.parked_draft,
                            warning,
                        );
                        return Action::None;
                    }
                    ForkCursorAnchor::AfterAgentMessage(_) | ForkCursorAnchor::AfterToolCall(_) => {
                        if let Some(pending) = self.pending_fork_checkout.take() {
                            self.editor.clear();
                            self.editor.insert_str(&pending.parked_draft);
                            self.restore_attachments(pending.parked_attachments);
                        } else if let Some(draft) = dialog.parked_draft
                            && self.editor.is_empty()
                        {
                            self.editor.insert_str(&draft);
                        }
                        return Action::Fork {
                            session_id: None,
                            cursor_id: Some(selected.cursor_id),
                            prompt: None,
                            command_draft: None,
                        };
                    }
                    ForkCursorAnchor::Other => return Action::None,
                }
            }
            KeyCode::Char(character)
                if !key.modifiers.intersects(
                    KeyModifiers::CONTROL | KeyModifiers::ALT | KeyModifiers::SUPER,
                ) && !character.is_control()
                    && dialog.query.chars().count() < 100 =>
            {
                dialog.query.push(character);
                let next = self.fork_point_candidates(&dialog);
                dialog.selected = next.len().saturating_sub(1);
                dialog.selected_cursor_id = next.get(dialog.selected).map(|c| c.cursor_id.clone());
                self.fork_point_dialog = Some(dialog);
                return Action::None;
            }
            _ => {}
        }
        Action::None
    }

    fn active_file_query_range(&self) -> Option<Range<usize>> {
        let text = self.editor.text();
        let cursor = self.editor.cursor();
        let start = text[..cursor]
            .char_indices()
            .rev()
            .find_map(|(index, character)| {
                character
                    .is_whitespace()
                    .then_some(index + character.len_utf8())
            })
            .unwrap_or(0);
        if cursor < start + 1 || text.as_bytes().get(start) != Some(&b'@') {
            return None;
        }
        let end = text[cursor..]
            .char_indices()
            .find_map(|(index, character)| character.is_whitespace().then_some(cursor + index))
            .unwrap_or(text.len());
        Some(start..end)
    }

    fn next_file_search_revision(&mut self) -> u64 {
        self.next_file_search_revision = self.next_file_search_revision.wrapping_add(1);
        self.next_file_search_revision
    }

    fn start_file_picker(&mut self, query_range: Range<usize>) -> Action {
        let revision = self.next_file_search_revision();
        let query = self.editor.text()[query_range.start + 1..query_range.end].to_string();
        self.file_picker = Some(FilePickerDialog {
            query_range,
            revision,
            activation: revision,
            selected: 0,
            matches: Vec::new(),
            status: FilePickerStatus::Loading,
        });
        Action::SearchFiles {
            query,
            revision,
            activation: revision,
        }
    }

    fn refresh_file_picker(&mut self, mut dialog: FilePickerDialog) -> Action {
        let Some(query_range) = self.active_file_query_range() else {
            self.file_picker = None;
            return Action::None;
        };
        let activation = dialog.activation;
        let revision = self.next_file_search_revision();
        let query = self.editor.text()[query_range.start + 1..query_range.end].to_string();
        dialog.query_range = query_range;
        dialog.revision = revision;
        dialog.selected = 0;
        dialog.status = FilePickerStatus::Loading;
        self.file_picker = Some(dialog);
        Action::SearchFiles {
            query,
            revision,
            activation,
        }
    }

    fn revalidate_file_picker(&mut self) {
        let Some(query_range) = self.active_file_query_range() else {
            self.file_picker = None;
            return;
        };
        if let Some(dialog) = &mut self.file_picker {
            dialog.query_range = query_range;
        }
    }

    fn handle_file_picker_key(&mut self, key: KeyEvent, mut dialog: FilePickerDialog) -> Action {
        match key.code {
            KeyCode::Esc => return Action::None,
            KeyCode::Up => dialog.selected = dialog.selected.saturating_sub(1),
            KeyCode::Down => {
                dialog.selected = (dialog.selected + 1).min(dialog.matches.len().saturating_sub(1));
            }
            KeyCode::Tab => {
                if let Some(item) = dialog.matches.get(dialog.selected) {
                    self.editor
                        .replace_range(dialog.query_range, &format!("@{}", item.relative_path));
                    return Action::None;
                }
            }
            KeyCode::Backspace => {
                self.editor.backspace();
                return self.refresh_file_picker(dialog);
            }
            KeyCode::Delete => {
                self.editor.delete_forward();
                return self.refresh_file_picker(dialog);
            }
            KeyCode::Left => {
                self.editor.move_left();
                self.file_picker = Some(dialog);
                self.revalidate_file_picker();
                return Action::None;
            }
            KeyCode::Right => {
                self.editor.move_right();
                self.file_picker = Some(dialog);
                self.revalidate_file_picker();
                return Action::None;
            }
            KeyCode::Char(character)
                if !key.modifiers.contains(KeyModifiers::CONTROL)
                    && !key.modifiers.contains(KeyModifiers::SUPER) =>
            {
                self.editor.insert_char(character);
                return self.refresh_file_picker(dialog);
            }
            _ => return Action::None,
        }
        self.file_picker = Some(dialog);
        Action::None
    }

    fn mark_pending_outcome_unknown(&mut self) {
        for pending in &mut self.pending_prompts {
            if !pending.status.is_draft() {
                pending.status = PendingPromptStatus::OutcomeUnknown;
            }
        }
    }

    fn close_queue_after_update(&mut self) {
        self.queue_handoff |= self.queue_focused;
        self.queue_focused = false;
        self.selected_prompt = None;
    }

    fn remove_pending_prompt(&mut self, index: usize) -> Option<PendingPrompt> {
        let pending = self.pending_prompts.remove(index)?;
        if self.pending_prompts.is_empty() {
            self.close_queue_after_update();
        } else if self.selected_prompt.as_ref() == Some(&pending.id) {
            self.selected_prompt = Some(
                self.pending_prompts[index.min(self.pending_prompts.len() - 1)]
                    .id
                    .clone(),
            );
        }
        Some(pending)
    }

    pub(super) fn start_prompt(
        &mut self,
        id: super::wire::RequestId,
        prompt: SubmittedPrompt,
        delivery: Option<super::wire::PromptDelivery>,
    ) {
        // The composer can accept new attachments before this request settles.
        // Do not reuse a number still visible in a pending or accepted prompt.
        self.reserve_attachment_numbers(&prompt.attachments);
        self.attachments.clear();
        self.next_attachment = self.submitted_attachment;
        self.pending_prompts.push_back(PendingPrompt {
            id,
            prompt,
            delivery,
            status: PendingPromptStatus::Waiting,
        });
    }

    pub(super) fn prompt_cancel_sent(&mut self, id: &super::wire::RequestId) {
        if let Some(pending) = self
            .pending_prompts
            .iter_mut()
            .find(|pending| &pending.id == id)
            && pending.status == PendingPromptStatus::Waiting
        {
            pending.status = PendingPromptStatus::Cancelling;
        }
    }

    fn finish_prompt(
        &mut self,
        id: &super::wire::RequestId,
        result: Result<super::wire::MessageId, agent_client_protocol::Error>,
    ) {
        let Some(index) = self
            .pending_prompts
            .iter()
            .position(|pending| &pending.id == id && !pending.status.is_draft())
        else {
            return;
        };
        match result {
            Ok(_) => {
                // Also correct if the user_message update has already arrived.
                if let Some(pending) = self.remove_pending_prompt(index) {
                    self.retain_attachment_files(&pending.prompt.attachments);
                }
            }
            Err(error)
                if self.pending_prompts[index].status == PendingPromptStatus::Cancelling
                    && error.code == super::wire::ErrorCode::RequestCancelled =>
            {
                self.remove_pending_prompt(index);
            }
            Err(error) => {
                self.pending_prompts[index].status =
                    if super::recovery::prompt_outcome_unknown(&error) {
                        PendingPromptStatus::OutcomeUnknown
                    } else {
                        PendingPromptStatus::Draft
                    };
                self.note(super::recovery::submission_error(&error));
            }
        }
    }

    fn handle_prompt_selection(&mut self, key: KeyEvent) -> Action {
        if key.code == KeyCode::Esc || key.code == KeyCode::F(2) {
            self.queue_focused = false;
            self.selected_prompt = None;
            return Action::None;
        }
        let Some(index) = self
            .pending_prompts
            .iter()
            .position(|pending| Some(&pending.id) == self.selected_prompt.as_ref())
        else {
            return Action::None;
        };
        let pending = &self.pending_prompts[index];
        match key.code {
            KeyCode::Up | KeyCode::Down => {
                let next = if key.code == KeyCode::Up {
                    index.saturating_sub(1)
                } else {
                    (index + 1).min(self.pending_prompts.len() - 1)
                };
                self.selected_prompt = Some(self.pending_prompts[next].id.clone());
            }
            KeyCode::Backspace | KeyCode::Delete if pending.status.is_draft() => {
                self.remove_pending_prompt(index);
            }
            KeyCode::Backspace | KeyCode::Delete
                if pending.status == PendingPromptStatus::Waiting =>
            {
                return Action::CancelPrompt {
                    id: pending.id.clone(),
                };
            }
            KeyCode::Enter if pending.status.is_draft() => {
                if self.pending_fork_checkout.is_some() {
                    self.toast("cancel or send the branch prompt before recalling a draft");
                    return Action::None;
                }
                if !self.editor.is_empty() {
                    self.toast("clear or send the current draft before recalling another");
                    return Action::None;
                }
                let Some(pending) = self.remove_pending_prompt(index) else {
                    return Action::None;
                };
                let prompt = pending.prompt;
                if pending.status == PendingPromptStatus::OutcomeUnknown {
                    self.toast(
                        "previous acceptance unknown; review the transcript before resubmitting",
                    );
                }
                self.queue_focused = false;
                self.selected_prompt = None;
                self.queue_handoff = false;
                self.editor.insert_str(&prompt.text);
                self.restore_attachments(prompt.attachments);
                self.sync_command_completion();
            }
            _ => {}
        }
        Action::None
    }

    pub fn begin_model_switch(&mut self, choice: ModelChoice, save_defaults: bool) -> Option<u64> {
        if self.model_switch.is_some() || self.working() {
            self.note("wait for the current operation before changing models");
            return None;
        }
        self.next_model_switch = self.next_model_switch.wrapping_add(1);
        let id = self.next_model_switch;
        self.model_switch = Some(ModelSwitch {
            id,
            choice,
            save_defaults,
            warning: None,
            selected: 2,
            cancelling: false,
        });
        Some(id)
    }

    /// Unbracketed paste arrives as a burst of ordinary key events.
    pub(super) fn in_paste_burst(&self, arrived: Instant) -> bool {
        // A synthetic clipboard submission may precede physical keys already
        // queued by the reader. A reversed timestamp is not a paste burst.
        self.last_key
            .and_then(|last| arrived.checked_duration_since(last))
            .is_some_and(|gap| gap < PASTE_GAP)
    }

    pub(super) fn can_start_file_picker(&self) -> bool {
        let at = self.editor.cursor();
        at == 0
            || self.editor.text()[..at]
                .chars()
                .next_back()
                .is_some_and(char::is_whitespace)
    }

    fn submitted_prompt(&self, text: &str) -> SubmittedPrompt {
        SubmittedPrompt {
            text: text.to_owned(),
            attachments: self
                .attachments
                .iter()
                .filter(|attachment| text.contains(&attachment.placeholder))
                .cloned()
                .collect(),
        }
    }

    /// Applies a key press, returning work for the event loop.
    pub(super) fn handle_key_at(&mut self, key: KeyEvent, arrived: Instant) -> Action {
        let pasted = self.in_paste_burst(arrived);
        if key.kind != KeyEventKind::Press {
            return Action::None;
        }
        if self
            .elicitations
            .front()
            .is_some_and(|pending| pending.reply.is_closed())
        {
            self.elicitations
                .retain(|pending| !pending.reply.is_closed());
            return Action::Redraw;
        }
        if let Some(pending) = self.elicitations.front_mut() {
            self.clipboard_route_epoch = self.clipboard_route_epoch.wrapping_add(1);
            if let Some(response) = pending.form.key(key)
                && let Some(pending) = self.elicitations.pop_front()
            {
                let _ = pending.reply.send(response);
            }
            // End the input burst before exposing a new page, queued form or
            // the composer. Buffered Enter must not act on an unseen target.
            return Action::Redraw;
        }
        if key.code == KeyCode::Char('c') && key.modifiers == KeyModifiers::SUPER {
            self.command_copy_observed = true;
        }
        // A focused child has a restricted key handler. Copy only its visible
        // selection here rather than forwarding arbitrary root actions to it.
        if ((key.code == KeyCode::Char('c') && key.modifiers == KeyModifiers::SUPER)
            || (key.code == KeyCode::Char('y') && key.modifiers.contains(KeyModifiers::CONTROL)))
            && let Some(id) = self.child_focus.as_ref()
        {
            return self
                .child_views
                .get(id)
                .and_then(|view| view.app.selection_text())
                .map_or(Action::None, Action::Copy);
        }
        if let Some(action) = self.handle_focus_key(key) {
            return action;
        }
        if let Some(pending) = self.model_switch.as_mut() {
            use kit_core::protocols::acp::model_switch::Decision;
            let cancel = key.code == KeyCode::Esc
                || (key.code == KeyCode::Char('c')
                    && key.modifiers.contains(KeyModifiers::CONTROL));
            if pending.warning.is_none() {
                if cancel {
                    if pending.cancelling {
                        return if key.code == KeyCode::Char('c') {
                            Action::Quit
                        } else {
                            Action::None
                        };
                    }
                    pending.cancelling = true;
                    return Action::Cancel;
                }
                return Action::None;
            }
            if cancel {
                self.model_switch = None;
                return Action::Redraw;
            }
            match key.code {
                KeyCode::Up => pending.selected = pending.selected.saturating_sub(1),
                KeyCode::Down | KeyCode::Tab => pending.selected = (pending.selected + 1) % 3,
                KeyCode::Enter => match pending.selected {
                    0 => return Action::ConfirmModelSwitch(Decision::Continue),
                    1 => return Action::ConfirmModelSwitch(Decision::Compact),
                    _ => self.model_switch = None,
                },
                _ => {}
            }
            return Action::Redraw;
        }
        if self.session_dialog.is_some() {
            self.last_key = Some(arrived);
            return self.handle_session_key(key, pasted);
        }
        if self.fork_point_dialog.is_some() {
            self.last_key = Some(arrived);
            return self.handle_fork_point_key(key, pasted);
        }
        if self.model_dialog.is_some() {
            return self.handle_model_key(key);
        }
        if self.effort_dialog.is_some() {
            return self.handle_effort_key(key);
        }
        if key.code == KeyCode::Char('c') && key.modifiers.contains(KeyModifiers::CONTROL) {
            self.file_picker = None;
            // A turn that will not stop must still be escapable: the second
            // ctrl+c leaves, which takes the agent process with it.
            if self.phase == Phase::Cancelling {
                return Action::Quit;
            }
            if self.working() {
                return self.request_cancel();
            }
            // A stray ctrl+c should not throw away a half-written prompt.
            if self.editor.text().is_empty() {
                return Action::Quit;
            }
            self.editor.clear();
            self.clipboard_route_epoch = self.clipboard_route_epoch.wrapping_add(1);
            self.toast("prompt cleared — ctrl+c again to quit");
            return Action::None;
        }
        if key.code == KeyCode::Char('d')
            && key.modifiers.contains(KeyModifiers::CONTROL)
            && self.editor.is_empty()
        {
            self.file_picker = None;
            return Action::Quit;
        }
        if key.modifiers == KeyModifiers::ALT
            && matches!(key.code, KeyCode::PageUp | KeyCode::PageDown)
            && self.page_children(key.code == KeyCode::PageDown)
        {
            return Action::None;
        }
        // Queue focus owns composer keys, not global task, view, or copy actions.
        // Ctrl+K is global only when it cancels background work; otherwise it
        // must not fall through and delete text from the parked composer.
        let global_key = match key.code {
            KeyCode::Char('b' | 'c') => key.modifiers == KeyModifiers::SUPER,
            KeyCode::Char('k') => {
                key.modifiers.contains(KeyModifiers::CONTROL)
                    && self
                        .focus_call()
                        .is_some_and(|call| call.backgrounded && call.running())
            }
            KeyCode::Char('y' | 'r' | 'l' | 'o' | 't') | KeyCode::Home | KeyCode::End => {
                key.modifiers.contains(KeyModifiers::CONTROL)
            }
            KeyCode::Up | KeyCode::Down => key.modifiers.contains(KeyModifiers::SHIFT),
            KeyCode::PageUp | KeyCode::PageDown => true,
            _ => false,
        };
        if self.queue_focused && !global_key {
            return self.handle_prompt_selection(key);
        }
        if self.queue_handoff && !global_key {
            let control = key.modifiers.contains(KeyModifiers::CONTROL);
            let command = key.modifiers.contains(KeyModifiers::SUPER);
            let destructive = matches!(
                key.code,
                KeyCode::Enter | KeyCode::Backspace | KeyCode::Delete
            ) || (control && matches!(key.code, KeyCode::Char('w' | 'u' | 'k')))
                || (key.modifiers.contains(KeyModifiers::ALT) && key.code == KeyCode::Char('d'));
            if destructive {
                self.toast("queue closed — type, move cursor or Esc before sending/deleting draft");
                return Action::None;
            }
            if key.code == KeyCode::Esc {
                self.queue_handoff = false;
                self.toast = None;
                return Action::None;
            }
            // Normal composer interaction stays responsive. View/task shortcuts
            // above do not acknowledge the changed focus, nor do repeat deletes.
            if matches!(
                key.code,
                KeyCode::Left
                    | KeyCode::Right
                    | KeyCode::Up
                    | KeyCode::Down
                    | KeyCode::Home
                    | KeyCode::End
                    | KeyCode::Tab
            ) || (matches!(key.code, KeyCode::Char(_)) && !control && !command)
                || (control && matches!(key.code, KeyCode::Char('a' | 'e' | 'j')))
            {
                self.queue_handoff = false;
                self.toast = None;
            }
        }
        if key.code == KeyCode::F(2) {
            let Some(pending) = self.pending_prompts.front() else {
                self.toast("no pending messages");
                return Action::None;
            };
            self.selected_prompt = Some(pending.id.clone());
            self.queue_focused = true;
            self.queue_handoff = false;
            self.file_picker = None;
            return Action::None;
        }
        self.last_key = Some(arrived);
        let control = key.modifiers.contains(KeyModifiers::CONTROL);
        let alt = key.modifiers.contains(KeyModifiers::ALT);
        let shift = key.modifiers.contains(KeyModifiers::SHIFT);
        let command = key.modifiers.contains(KeyModifiers::SUPER);
        let file_picker_key = match key.code {
            KeyCode::Char(_) => !control && !alt && !command,
            KeyCode::Esc
            | KeyCode::Up
            | KeyCode::Down
            | KeyCode::Tab
            | KeyCode::Backspace
            | KeyCode::Delete
            | KeyCode::Left
            | KeyCode::Right => key.modifiers.is_empty(),
            _ => false,
        };
        let pasted_input =
            pasted && matches!(key.code, KeyCode::Char(_) | KeyCode::Tab | KeyCode::Enter);
        if !pasted_input
            && file_picker_key
            && let Some(dialog) = self.file_picker.take()
        {
            return self.handle_file_picker_key(key, dialog);
        }
        self.file_picker = None;
        // `cmd` only reaches the client in terminals that speak the Kitty
        // keyboard protocol; the control equivalents cover the rest.
        let word = alt || control;
        let line = command || control;

        self.sync_command_completion();
        let completions = self.command_completions();
        if !completions.is_empty() && key.modifiers.is_empty() {
            match key.code {
                KeyCode::Esc => {
                    self.command_completion_dismissed =
                        self.command_completion_prefix().map(str::to_string);
                    return Action::None;
                }
                KeyCode::Up => {
                    self.command_completion_selected =
                        self.command_completion_selected.saturating_sub(1);
                    return Action::None;
                }
                KeyCode::Down => {
                    self.command_completion_selected = (self.command_completion_selected + 1)
                        .min(completions.len().saturating_sub(1));
                    return Action::None;
                }
                KeyCode::Tab | KeyCode::Enter if key.code == KeyCode::Tab || !pasted => {
                    let selected = self
                        .command_completion_selected
                        .min(completions.len().saturating_sub(1));
                    let replacement = completions[selected].name.clone();
                    self.editor.replace_command_token(&replacement);
                    self.command_completion_query = Some(replacement.clone());
                    self.command_completion_dismissed = Some(replacement);
                    if key.code == KeyCode::Tab {
                        return Action::None;
                    }
                    // Enter submits the completed command through the normal safety checks.
                }
                _ => {}
            }
        }

        match key.code {
            KeyCode::Char('b') if key.modifiers == KeyModifiers::SUPER => {
                let Some(call_id) = self.newest_foreground_compose().map(|call| call.id.clone())
                else {
                    self.toast("no foreground compose call is running");
                    return Action::None;
                };
                return Action::DetachCompose(call_id);
            }
            KeyCode::Char('k')
                if control
                    && self
                        .focus_call()
                        .is_some_and(|call| call.backgrounded && call.running()) =>
            {
                return Action::CancelBackground(
                    self.focus_call()
                        .map(|call| call.id.clone())
                        .unwrap_or_default(),
                );
            }
            KeyCode::Char('c') if key.modifiers == KeyModifiers::SUPER => {
                if let Some(text) = self.selection_text() {
                    self.toast("copied selection");
                    return Action::Copy(text);
                }
                return Action::None;
            }
            KeyCode::Char('y') if control => {
                if let Some(text) = self.selection_text() {
                    self.toast("copied selection");
                    return Action::Copy(text);
                }
                let Some(text) = self.latest_agent_text() else {
                    self.toast("no agent response to copy");
                    return Action::None;
                };
                self.toast("copied latest agent response as Markdown");
                return Action::Copy(text);
            }
            KeyCode::Esc => {
                if self.pending_fork_checkout.is_some() {
                    self.cancel_provisional_fork_checkout();
                    return Action::None;
                }
                if self.working() {
                    return self.request_cancel();
                }
                self.toast = None;
            }
            KeyCode::Enter if key.modifiers.is_empty() && !pasted => {
                if !self.pending_clipboard.is_empty() {
                    self.toast("waiting for clipboard paste before submitting");
                    return Action::None;
                }
                if self.editor.is_empty() {
                    return Action::None;
                }
                if let Some(pending) = self.pending_fork_checkout.as_ref() {
                    if pending.revoked {
                        self.toast(
                            "selected branch point is no longer available; press Esc to restore your draft",
                        );
                        return Action::None;
                    }
                    if self.working() || self.has_unsettled_prompts() {
                        self.toast("wait for the current turn to settle before branching");
                        return Action::None;
                    }
                    let cursor_id = pending.cursor_id.clone();
                    let input = self.editor.submit();
                    self.clipboard_route_epoch = self.clipboard_route_epoch.wrapping_add(1);
                    return Action::Fork {
                        session_id: None,
                        cursor_id: Some(cursor_id),
                        prompt: Some(self.submitted_prompt(&input)),
                        command_draft: None,
                    };
                }
                if let Parsed::Usage { provider } =
                    parse(self.editor.text(), !self.auth_methods.is_empty())
                {
                    let provider = provider.map(str::to_owned);
                    self.editor.submit();
                    self.clipboard_route_epoch = self.clipboard_route_epoch.wrapping_add(1);
                    return Action::Usage(provider);
                }
                let live_toggle = !self.select_modes.contains("persistent")
                    && matches!(
                        parse(self.editor.text(), !self.auth_methods.is_empty()),
                        Parsed::ExecutionMode("persistent", _)
                    );
                let delivery = if self.working() && !live_toggle {
                    if self.phase != Phase::Working {
                        self.toast("the agent is waiting for required input");
                        return Action::None;
                    }
                    let input = self.editor.text();
                    if !matches!(
                        parse(input, !self.auth_methods.is_empty()),
                        Parsed::Prompt(_)
                    ) || known_token(
                        input,
                        &self.available_commands,
                        !self.auth_methods.is_empty(),
                    )
                    .is_some()
                    {
                        self.toast("commands are available only while idle");
                        return Action::None;
                    }
                    if self.can_steer {
                        Some(super::wire::PromptDelivery::Steer)
                    } else if self.can_queue {
                        Some(super::wire::PromptDelivery::Queue)
                    } else {
                        self.toast("this agent does not support steering or queueing");
                        return Action::None;
                    }
                } else {
                    None
                };
                if let Parsed::Branch { query } =
                    parse(self.editor.text(), !self.auth_methods.is_empty())
                {
                    if !self.can_fork {
                        self.toast("this agent does not support session forking");
                        return Action::None;
                    }
                    if self.working() || self.has_unsettled_prompts() {
                        self.toast("wait for the current turn to settle before branching");
                        return Action::None;
                    }
                    let query = query.map(str::to_owned);
                    let stashed_draft = self.editor.stashed_draft().map(str::to_owned);
                    self.editor.submit();
                    self.clipboard_route_epoch = self.clipboard_route_epoch.wrapping_add(1);
                    self.open_fork_point_dialog(query.as_deref(), stashed_draft);
                    return Action::None;
                }
                let input = self.editor.submit();
                // Pending clipboard reads belong to the submitted draft, not
                // the empty composer that replaces it (including commands).
                self.clipboard_route_epoch = self.clipboard_route_epoch.wrapping_add(1);
                return match parse(&input, !self.auth_methods.is_empty()) {
                    Parsed::Usage { provider } => Action::Usage(provider.map(str::to_owned)),
                    Parsed::New { prompt } => Action::New {
                        prompt: prompt.map(str::to_string),
                        presentation: SessionPresentation::Welcome,
                    },
                    Parsed::Clear { prompt } => Action::New {
                        prompt: prompt.map(str::to_string),
                        presentation: SessionPresentation::Conversation,
                    },
                    Parsed::Fork { prompt } => {
                        if !self.can_fork {
                            self.editor.insert_str(&input);
                            self.toast("this agent does not support session forking");
                            Action::None
                        } else if self.working() || self.has_unsettled_prompts() {
                            self.editor.insert_str(&input);
                            self.toast("wait for the current turn to settle before forking");
                            Action::None
                        } else {
                            let submitted = prompt.map(|text| self.submitted_prompt(text));
                            Action::Fork {
                                session_id: None,
                                cursor_id: None,
                                prompt: submitted,
                                command_draft: Some(input),
                            }
                        }
                    }
                    Parsed::Branch { .. } => Action::None,
                    Parsed::Resume {
                        session_id: Some(session_id),
                    } => Action::Resume(session_id.to_string()),
                    Parsed::Resume { session_id: None } => {
                        self.toast("usage: /resume <session-id>");
                        Action::None
                    }
                    Parsed::Sessions => {
                        if self.session_catalog_pending {
                            self.toast("session catalog scan is already in progress");
                            Action::None
                        } else {
                            self.session_catalog_pending = true;
                            Action::ListSessions
                        }
                    }
                    Parsed::Close => Action::Close,
                    Parsed::Agents => {
                        self.toggle_agents();
                        Action::None
                    }
                    Parsed::Login { method_id } => {
                        let method = method_id
                            .and_then(|method_id| {
                                self.auth_methods
                                    .iter()
                                    .find(|method| method.method_id.0.as_ref() == method_id)
                            })
                            .or_else(|| {
                                (method_id.is_none() && self.auth_methods.len() == 1)
                                    .then(|| &self.auth_methods[0])
                            });
                        if let Some(method) = method {
                            Action::Login(method.clone())
                        } else {
                            let ids = self
                                .auth_methods
                                .iter()
                                .map(|method| method.method_id.0.as_ref())
                                .collect::<Vec<_>>()
                                .join("|");
                            self.toast(format!("usage: /login <{ids}>"));
                            Action::None
                        }
                    }
                    Parsed::Model { query: Some(query) } => match self.closest_model(query) {
                        Some(choice) => Action::SelectModel {
                            choice,
                            save_defaults: false,
                        },
                        None => {
                            self.toast(format!("no model matches {query:?}"));
                            Action::None
                        }
                    },
                    Parsed::Model { query: None } => {
                        let (active, signed_out) = self.provider_rows();
                        if active.is_empty() && signed_out.is_empty() {
                            self.toast("no models are available");
                        } else {
                            self.open_model_dialog();
                        }
                        Action::None
                    }
                    Parsed::ExecutionMode(id, value) => {
                        let Some(&current) = self.execution_modes.get(id) else {
                            self.toast(format!("{id} mode is not available"));
                            return Action::None;
                        };
                        let enabled = match value {
                            None => !current,
                            Some("on") => true,
                            Some("off") => false,
                            Some(_) => {
                                self.toast(format!("usage: /{id} [on|off]"));
                                return Action::None;
                            }
                        };
                        Action::SelectExecutionMode { id, enabled }
                    }
                    Parsed::Effort { value: Some(value) } => {
                        if self.effort_choices.iter().any(|choice| choice.id == value) {
                            Action::SelectEffort {
                                effort: value.to_string(),
                                save_defaults: false,
                            }
                        } else {
                            self.toast(format!("unknown reasoning effort {value:?}"));
                            Action::None
                        }
                    }
                    Parsed::Effort { value: None } => {
                        if self.effort_choices.is_empty() {
                            self.toast("reasoning effort is not available");
                        } else {
                            let selected = self
                                .effort_choices
                                .iter()
                                .position(|choice| choice.id == self.reasoning_effort)
                                .unwrap_or(0);
                            self.effort_dialog = Some(EffortDialog {
                                selected,
                                save_defaults: false,
                            });
                        }
                        Action::None
                    }
                    Parsed::Pursue { goal } => {
                        if !self.execution_modes.contains_key("persistent") {
                            self.editor.insert_str(&input);
                            self.toast("persistent mode is not available");
                            return Action::None;
                        }
                        let goal = goal.unwrap_or("Continue pursuing the existing theme of our conversation. Infer the goal from the conversation so far.");
                        Action::Submit {
                            prompt: self.submitted_prompt(goal),
                            delivery: None,
                            pursue_draft: Some(input),
                        }
                    }
                    Parsed::Prompt(prompt) => Action::Submit {
                        prompt: self.submitted_prompt(prompt),
                        pursue_draft: None,
                        delivery,
                    },
                };
            }
            KeyCode::Enter => self.editor.insert_char('\n'),
            KeyCode::Char('j') if control => self.editor.insert_char('\n'),
            KeyCode::Tab => self.editor.insert_str("    "),
            KeyCode::Backspace if command => {
                self.delete_with_attachments(true, Editor::delete_to_line_start);
            }
            KeyCode::Backspace if alt || control => {
                self.delete_with_attachments(true, Editor::delete_word_back);
            }
            KeyCode::Backspace => self.delete_with_attachments(true, Editor::backspace),
            KeyCode::Delete if word => {
                self.delete_with_attachments(false, Editor::delete_word_forward);
            }
            KeyCode::Delete => self.delete_with_attachments(false, Editor::delete_forward),
            KeyCode::Char('w') if control => {
                self.delete_with_attachments(true, Editor::delete_word_back);
            }
            KeyCode::Char('u') if control => {
                self.delete_with_attachments(true, Editor::delete_to_line_start);
            }
            KeyCode::Char('k') if control => {
                self.delete_with_attachments(false, Editor::delete_to_line_end);
            }
            KeyCode::Char('d') if alt => {
                self.delete_with_attachments(false, Editor::delete_word_forward);
            }
            // Legacy terminal encoding reports option+left/right as alt+b/f.
            KeyCode::Char('b') if alt => self.editor.move_word_left(),
            KeyCode::Char('f') if alt => self.editor.move_word_right(),
            KeyCode::Char('a') if control => self.editor.move_line_start(),
            KeyCode::Char('e') if control => self.editor.move_line_end(),
            KeyCode::Char('r') if control => self.toggle_agents(),
            KeyCode::Char('l') if control => self.show_logs = !self.show_logs,
            KeyCode::Char('o') if control => self.toggle_last_output(),
            KeyCode::Char('t') if control => self.toggle_thoughts(),
            KeyCode::Left if line => self.editor.move_line_start(),
            KeyCode::Right if line => self.editor.move_line_end(),
            KeyCode::Left if alt => self.editor.move_word_left(),
            KeyCode::Right if alt => self.editor.move_word_right(),
            KeyCode::Left => self.editor.move_left(),
            KeyCode::Right => self.editor.move_right(),
            KeyCode::Up if shift => self.scroll_by(-1),
            KeyCode::Down if shift => self.scroll_by(1),
            KeyCode::Up => {
                if !self.editor.move_row_up(self.prompt_width) && self.editor.has_history() {
                    // Cancel before history parks the draft: pending markers
                    // must never be restored without their paste tracking.
                    self.cancel_clipboard_placeholders();
                    self.editor.history_prev();
                }
            }
            KeyCode::Down => {
                if !self.editor.move_row_down(self.prompt_width) {
                    self.editor.history_next();
                }
            }
            KeyCode::Home if control => self.scroll_to_top(),
            KeyCode::End if control => self.scroll_to_bottom(),
            KeyCode::Home => self.editor.move_line_start(),
            KeyCode::End => self.editor.move_line_end(),
            KeyCode::PageUp => self.scroll_by(-(self.viewport.max(2) as isize - 1)),
            KeyCode::PageDown => self.scroll_by(self.viewport.max(2) as isize - 1),
            KeyCode::Char('@') if !control && !command && !pasted => {
                let at = self.editor.cursor();
                let eligible = self.can_start_file_picker();
                self.editor.insert_char('@');
                if eligible {
                    return self.start_file_picker(at..at + 1);
                }
            }
            KeyCode::Char(character) if !control && !command => self.editor.insert_char(character),
            _ => {}
        }
        self.sync_command_completion();
        if self.follow {
            self.scroll = usize::MAX;
        }
        Action::None
    }

    /// Returns the latest agent response exactly as received, including text
    /// split around tool calls. Rendering and wrapping never touch this source.
    fn latest_agent_text(&self) -> Option<String> {
        (!self.latest_agent_source.is_empty()).then(|| self.latest_agent_source.clone())
    }

    fn request_cancel(&mut self) -> Action {
        if self.phase == Phase::Cancelling {
            self.toast("still stopping — ctrl+c leaves");
            return Action::None;
        }
        self.phase = Phase::Cancelling;
        self.toast("interrupting the turn");
        Action::Cancel
    }

    pub fn handle_mouse(&mut self, mouse: MouseEvent) -> Action {
        if !self.elicitations.is_empty() {
            return Action::None;
        }
        if let Some(action) = self.handle_focus_mouse(mouse) {
            return action;
        }
        if self.model_switch.is_some() {
            return Action::None;
        }
        match mouse.kind {
            MouseEventKind::ScrollUp if self.mouse_in_agents(mouse.column, mouse.row) => {
                self.scroll_agents_by(-3);
                return Action::Redraw;
            }
            MouseEventKind::ScrollDown if self.mouse_in_agents(mouse.column, mouse.row) => {
                self.scroll_agents_by(3);
                return Action::Redraw;
            }
            MouseEventKind::ScrollUp => {
                self.scroll_by(-3);
                return Action::Redraw;
            }
            MouseEventKind::ScrollDown => {
                self.scroll_by(3);
                return Action::Redraw;
            }
            MouseEventKind::Down(MouseButton::Left)
                if self
                    .transcript_bar
                    .contains((mouse.column, mouse.row).into()) =>
            {
                self.press = None;
                self.selection = None;
                let cell = usize::from(mouse.row - self.transcript_bar.y);
                let (start, length) = self.scrollbar_thumb();
                self.scrollbar_grab = Some(if (start..start + length).contains(&cell) {
                    // Grabbing the thumb leaves the view where it is.
                    (cell - start, mouse.row)
                } else {
                    // A press on the track centers the thumb under the pointer.
                    let grab = length / 2;
                    self.drag_scrollbar(mouse.row, grab);
                    (grab, mouse.row)
                });
                return Action::Redraw;
            }
            MouseEventKind::Drag(MouseButton::Left) if self.scrollbar_grab.is_some() => {
                let (grab, last_row) = self.scrollbar_grab.unwrap_or_default();
                // Sideways motion keeps the offset; many offsets share a row.
                if mouse.row == last_row {
                    return Action::None;
                }
                self.scrollbar_grab = Some((grab, mouse.row));
                return if self.drag_scrollbar(mouse.row, grab) {
                    Action::Redraw
                } else {
                    Action::None
                };
            }
            MouseEventKind::Up(MouseButton::Left) if self.scrollbar_grab.is_some() => {
                self.scrollbar_grab = None;
                return Action::None;
            }
            MouseEventKind::Down(MouseButton::Left) => {
                // Clears a drag whose release was lost, such as one let go
                // outside the terminal.
                self.scrollbar_grab = None;
                let dismissed = self.selection.take().is_some();
                self.press = Some((mouse.column as usize, mouse.row as usize, dismissed));
                if dismissed {
                    return Action::Redraw;
                }
            }
            MouseEventKind::Drag(MouseButton::Left) => {
                let Some((column, row, _)) = self.press else {
                    return Action::None;
                };
                let Some(anchor) = self.transcript_position(column, row) else {
                    return Action::None;
                };
                let head =
                    self.transcript_position_clamped(mouse.column as usize, mouse.row as usize);
                let next = Some(Selection { anchor, head });
                if self.selection == next {
                    return Action::None;
                }
                self.selection = next;
                return Action::Redraw;
            }
            MouseEventKind::Up(MouseButton::Left) => {
                let press = self.press.take();
                // A drag that produced a selection is not a click.
                if self.selection.is_some() {
                    return Action::None;
                }
                if let Some((column, row, false)) = press {
                    return self.click(column, row);
                }
            }
            _ => {}
        }
        Action::None
    }

    fn mouse_in_agents(&self, column: u16, row: u16) -> bool {
        self.agents_area.width > 0
            && self.agents_area.height > 0
            && column >= self.agents_area.x
            && column < self.agents_area.x.saturating_add(self.agents_area.width)
            && row >= self.agents_area.y
            && row < self.agents_area.y.saturating_add(self.agents_area.height)
    }

    pub(super) fn clear_transcript_interaction(&mut self) {
        self.selection = None;
        self.press = None;
    }

    /// The scrollbar thumb's first row and length within the track, matching
    /// how ratatui draws `ScrollbarState::new(bottom).position(scroll)`.
    fn scrollbar_thumb(&self) -> (usize, usize) {
        let track = usize::from(self.transcript_bar.height);
        let bottom = self.total_lines.saturating_sub(self.viewport);
        let span = (bottom.saturating_sub(1) + track).max(1);
        let length = ((track * track + span / 2) / span).clamp(1, track.max(1));
        let start = (self.scroll.min(bottom) * track + span / 2) / span;
        (start.min(track.saturating_sub(length)), length)
    }

    /// Scrolls so the thumb's grabbed cell sits on `row`, returning whether
    /// the view moved. Rows past either end clamp, so a drag can leave the
    /// bar; the last thumb row resumes following the bottom.
    fn drag_scrollbar(&mut self, row: u16, grab: usize) -> bool {
        let bar = self.transcript_bar;
        let track = usize::from(bar.height);
        if track == 0 {
            return false;
        }
        let bottom = self.total_lines.saturating_sub(self.viewport);
        let (start, length) = self.scrollbar_thumb();
        let last = track - length;
        let target = usize::from(row.saturating_sub(bar.y))
            .saturating_sub(grab)
            .min(last);
        // Many offsets draw the thumb on one row; keep the current one while
        // the thumb stays put mid-track, or fills the track. A thumb pushed
        // against either end still snaps to that end.
        if last == 0 || (target == start && target != 0 && target != last) {
            return false;
        }
        // The smallest scroll whose thumb rounds to `target`, so a dragged
        // thumb lands exactly where it is drawn.
        let span = bottom.saturating_sub(1) + track;
        let scroll = match target {
            0 => 0,
            target if target == last => bottom,
            target => ((2 * target - 1) * span).div_ceil(2 * track).min(bottom),
        };
        let follow = scroll >= bottom;
        let moved = scroll != self.scroll.min(bottom) || follow != self.follow;
        self.scroll = scroll;
        self.follow = follow;
        moved
    }

    /// Maps a screen cell to (absolute transcript line, column), if it is
    /// inside the transcript area.
    fn transcript_position(&self, column: usize, row: usize) -> Option<(usize, usize)> {
        if self.scroll == usize::MAX || self.viewport == 0 {
            return None;
        }
        let offset = row.checked_sub(self.transcript_top)?;
        let inside = offset < self.viewport
            && column >= self.transcript_left
            && column < self.transcript_left + self.transcript_width;
        inside.then(|| (self.scroll + offset, column - self.transcript_left))
    }

    /// Like [`Self::transcript_position`], but clamps a cell outside the
    /// transcript to its nearest edge so a drag can leave the area.
    fn transcript_position_clamped(&self, column: usize, row: usize) -> (usize, usize) {
        let last_row = self.transcript_top + self.viewport.saturating_sub(1);
        let row = row.clamp(self.transcript_top, last_row);
        let last_column = self.transcript_left + self.transcript_width.saturating_sub(1);
        let column = column.clamp(self.transcript_left, last_column);
        (
            self.scroll + (row - self.transcript_top),
            column - self.transcript_left,
        )
    }

    /// The command that reopens this session from a shell.
    pub fn resume_command(&self) -> Option<String> {
        let id = self.session_id.as_deref()?;
        let root = self.root.display().to_string();
        let root = if root.is_empty()
            || !root
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || "_@%+=:,./-".contains(c))
        {
            format!("'{}'", root.replace('\'', "'\\''"))
        } else {
            root
        };
        Some(format!("kit tui --root {root} --resume {id}"))
    }

    fn mouse_in(area: Rect, column: usize, row: usize) -> bool {
        area.width > 0
            && area.height > 0
            && column >= usize::from(area.x)
            && column < usize::from(area.x) + usize::from(area.width)
            && row >= usize::from(area.y)
            && row < usize::from(area.y) + usize::from(area.height)
    }

    /// Copies the resume command, code, opens links, or folds tool output at
    /// the clicked cell.
    fn click(&mut self, column: usize, row: usize) -> Action {
        if Self::mouse_in(self.session_area, column, row)
            && let Some(command) = self.resume_command()
        {
            self.toast("copied resume command");
            return Action::Copy(command);
        }
        if self.scroll == usize::MAX {
            return Action::None;
        }
        let Some(offset) = row.checked_sub(self.transcript_top) else {
            return Action::None;
        };
        let inside = offset < self.viewport
            && column >= self.transcript_left
            && column < self.transcript_left + self.transcript_width;
        if !inside {
            return Action::None;
        }
        if let Some(url) = self.clicked_link(column, offset) {
            if url.starts_with("kit-image:") {
                let Some(image) = self.blocks.iter().find_map(|block| {
                    let Block::User(message) = block else {
                        return None;
                    };
                    message
                        .images
                        .iter()
                        .find(|image| image.open_target() == url)
                }) else {
                    return Action::None;
                };
                // Files retained by an earlier open or admission need no worker
                // round trip; only misses copy the source and materialize.
                if let Some(uri) = self.attachment_cache.image_uri(image.key) {
                    open_url(&uri);
                    return Action::None;
                }
                return Action::OpenUserImage(image.clone());
            }
            open_url(&url);
            return Action::None;
        }
        let code = self
            .row_code
            .get(offset)
            .and_then(Option::as_ref)
            .and_then(|hit| self.blocks.get(hit.block).map(|block| (block, hit)))
            .and_then(|(block, hit)| match block {
                Block::Agent(source) => source.get(hit.range.clone()),
                Block::AgentParts(parts) => {
                    let mut offset = 0;
                    parts.iter().find_map(|part| {
                        let AgentPart::Text(source) = part else {
                            return None;
                        };
                        let start = offset;
                        offset += source.len();
                        if hit.range.start >= start && hit.range.end <= offset {
                            source.get(hit.range.start - start..hit.range.end - start)
                        } else {
                            None
                        }
                    })
                }
                _ => None,
            })
            .map(str::to_string);
        if let Some(code) = code {
            self.toast("copied code block");
            return Action::Copy(code);
        }
        if let Some(Some(id)) = self.row_calls.get(offset).cloned() {
            self.focus_call_by_id(id.to_string());
            self.toggle_output(&id);
        }
        Action::None
    }

    fn clicked_link(&self, column: usize, offset: usize) -> Option<String> {
        if self.scroll == usize::MAX {
            return None;
        }
        let column = column.checked_sub(self.transcript_left)?;
        self.row_links
            .get(offset)?
            .iter()
            .find(|link| column >= link.start && column < link.end)
            .map(|link| link.url.clone())
    }

    /// The cached row behind an absolute transcript line. `None` covers the
    /// separator rows between blocks and lines outside the cache.
    fn transcript_row(&self, line: usize) -> Option<(usize, &CachedTranscriptRow)> {
        let total = self.transcript_prefixes.last().copied()?;
        if line >= total || self.blocks.is_empty() {
            return None;
        }
        let block = self
            .transcript_prefixes
            .partition_point(|prefix| *prefix <= line)
            .saturating_sub(1)
            .min(self.blocks.len() - 1);
        let span_start = self.transcript_prefixes[block];
        let content_start = span_start + usize::from(span_start > 0);
        let row = line.checked_sub(content_start)?;
        self.transcript_cache
            .get(block)?
            .as_ref()?
            .rows
            .get(row)
            .map(|cached| (block, cached))
    }

    /// The selected text, reconstructed from the rendered rows: rows wrapped
    /// from one logical line rejoin, trailing padding is dropped, and fenced
    /// code loses the two-column display gutter it is drawn with.
    pub fn selection_text(&self) -> Option<String> {
        let selection = self.selection?;
        let (start, end) = selection.ordered();
        let mut lines: Vec<String> = Vec::new();
        type LogicalLine<'a> = (usize, Option<&'a str>, usize);
        let mut pending: Option<(Option<LogicalLine<'_>>, String)> = None;
        for line in start.0..=end.0 {
            let Some((block, row)) = self.transcript_row(line) else {
                if let Some((_, text)) = pending.take() {
                    lines.push(text);
                }
                lines.push(String::new());
                continue;
            };
            let text: String = row
                .0
                .spans
                .iter()
                .map(|span| span.content.as_ref())
                .collect();
            let from = if line == start.0 { start.1 } else { 0 };
            let to = if line == end.0 { end.1 + 1 } else { usize::MAX };
            let mut fragment = column_slice(&text, from, to);
            if row.1.1.is_some() && from < 2 && (text.starts_with('│') || text.starts_with("  "))
            {
                fragment = column_slice(fragment, 2 - from, usize::MAX);
            }
            let fragment = fragment.trim_end().to_string();
            // Grouped rows share the displayed cache block, not their source.
            // Keep each canonical call's logical lines distinct when copying.
            let logical = row.1.2.map(|index| (block, row.1.0.as_deref(), index));
            match &mut pending {
                Some((Some(previous), joined)) if logical == Some(*previous) => {
                    let fragment = fragment.trim_start();
                    if !fragment.is_empty() {
                        joined.push_str(&row.3);
                        joined.push_str(fragment);
                    }
                }
                _ => {
                    if let Some((_, text)) = pending.replace((logical, fragment)) {
                        lines.push(text);
                    }
                }
            }
        }
        if let Some((_, text)) = pending {
            lines.push(text);
        }
        let text = lines.join("\n");
        let text = text.trim_matches('\n');
        (!text.trim().is_empty()).then(|| text.to_string())
    }
}

/// The substring of `text` covering display columns `[from, to)`.
fn column_slice(text: &str, from: usize, to: usize) -> &str {
    use unicode_width::UnicodeWidthChar;

    let mut column = 0;
    let mut start = None;
    let mut end = text.len();
    for (index, character) in text.char_indices() {
        let width = character.width().unwrap_or(0);
        if width > 0 && column >= to {
            end = index;
            break;
        }
        if start.is_none() && column + width > from {
            start = Some(index);
        }
        column += width;
    }
    start.and_then(|start| text.get(start..end)).unwrap_or("")
}

#[cfg(target_os = "macos")]
fn open_url(url: &str) {
    let _ = Command::new("open")
        .arg(url)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn();
}

#[cfg(target_os = "linux")]
fn open_url(url: &str) {
    let display = std::env::var_os("DISPLAY");
    let wayland_display = std::env::var_os("WAYLAND_DISPLAY");
    if !has_graphical_session(display.as_deref(), wayland_display.as_deref()) {
        return;
    }
    let _ = Command::new("xdg-open")
        .arg(url)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn();
}

#[cfg(any(test, target_os = "linux"))]
fn has_graphical_session(display: Option<&OsStr>, wayland_display: Option<&OsStr>) -> bool {
    [display, wayland_display]
        .into_iter()
        .flatten()
        .any(|value| !value.is_empty())
}

#[cfg(windows)]
fn open_url(url: &str) {
    use std::os::windows::ffi::OsStrExt as _;
    use windows_sys::Win32::UI::{Shell::ShellExecuteW, WindowsAndMessaging::SW_SHOWNORMAL};

    if url.contains('\0') {
        return;
    }
    let operation = std::ffi::OsStr::new("open")
        .encode_wide()
        .chain(Some(0))
        .collect::<Vec<_>>();
    let target = std::ffi::OsStr::new(url)
        .encode_wide()
        .chain(Some(0))
        .collect::<Vec<_>>();
    // SAFETY: both buffers are NUL-terminated UTF-16 strings and live for the call.
    unsafe {
        ShellExecuteW(
            std::ptr::null_mut(),
            operation.as_ptr(),
            target.as_ptr(),
            std::ptr::null(),
            std::ptr::null(),
            SW_SHOWNORMAL,
        );
    }
}

#[cfg(not(any(target_os = "macos", target_os = "linux", windows)))]
fn open_url(_url: &str) {}

/// Display metadata for one row in the lineage-grouped session picker.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct SessionLineageRow {
    /// Tree-connector prefix drawn before the row (empty for roots).
    pub(crate) prefix: String,
    /// Parent session ID when the parent is absent from the workspace catalog
    /// (or replaced by a different session incarnation). Never set for edges
    /// rejected to break a cycle.
    pub(crate) orphan_parent: Option<String>,
    /// Parent session ID when a session with that ID exists in the catalog but
    /// lacks a matching durable incarnation (e.g. legacy v8 parent without an
    /// incarnation), so the link cannot be confirmed against ID reuse.
    pub(crate) unverified_parent: Option<String>,
    /// Immediate parent session ID when indentation reached the depth cap, so
    /// capped descendants stay distinguishable from siblings in the same column.
    pub(crate) capped_parent: Option<String>,
    /// Nesting depth in the lineage forest (`0` for roots).
    pub(crate) depth: usize,
}

/// Groups sessions into a cycle-safe lineage forest ordered by each family's
/// most recent activity, returning display-ordered entries and structured row
/// metadata. Runs iteratively in O(N) traversal time so deep chains cannot
/// stall or overflow the stack. When no entry has `forked_from`, the original
/// order is preserved with empty row metadata.
pub(crate) fn arrange_session_lineage(
    entries: Vec<kit_core::session::CatalogEntry>,
) -> (Vec<kit_core::session::CatalogEntry>, Vec<SessionLineageRow>) {
    let count = entries.len();
    if count == 0 || entries.iter().all(|entry| entry.forked_from.is_none()) {
        return (entries, vec![SessionLineageRow::default(); count]);
    }
    let id_to_index: HashMap<&str, usize> = entries
        .iter()
        .enumerate()
        .map(|(index, entry)| (entry.id.as_str(), index))
        .collect();
    let mut candidate_parent: Vec<Option<usize>> = vec![None; count];
    let mut missing_parent: Vec<bool> = vec![false; count];
    let mut unverified_parent: Vec<bool> = vec![false; count];
    for (index, entry) in entries.iter().enumerate() {
        let Some(parent_id) = entry.forked_from.as_deref() else {
            continue;
        };
        let Some(&parent_idx) = id_to_index.get(parent_id) else {
            missing_parent[index] = true;
            continue;
        };
        if parent_idx == index {
            continue;
        }
        // Only attach when both parent and fork carry matching durable
        // incarnations; two missing incarnations cannot prove the session was
        // not deleted and recreated with the same ID by an older binary.
        match (
            entries[parent_idx].session_incarnation.as_deref(),
            entry.forked_from_incarnation.as_deref(),
        ) {
            (Some(parent_inc), Some(expected_inc)) if parent_inc == expected_inc => {
                candidate_parent[index] = Some(parent_idx);
            }
            (None, None) => {
                unverified_parent[index] = true;
            }
            _ => {
                missing_parent[index] = true;
            }
        }
    }

    // Break cycles in the functional candidate graph iteratively in O(N).
    // state: 0 = unvisited, 1 = on current walk, 2 = settled.
    let mut state: Vec<u8> = vec![0; count];
    let mut walk: Vec<usize> = Vec::new();
    for start in 0..count {
        if state[start] != 0 {
            continue;
        }
        let mut curr = start;
        while state[curr] == 0 {
            state[curr] = 1;
            walk.push(curr);
            if let Some(next) = candidate_parent[curr] {
                curr = next;
            } else {
                break;
            }
        }
        if state[curr] == 1
            && let Some(&closing) = walk.last()
        {
            // Reject the cycle-closing edge; do not mark it as a missing parent.
            candidate_parent[closing] = None;
        }
        for node in walk.drain(..) {
            state[node] = 2;
        }
    }

    let mut children: Vec<Vec<usize>> = vec![Vec::new(); count];
    let mut roots: Vec<usize> = Vec::new();
    for (index, parent) in candidate_parent.iter().enumerate() {
        if let Some(parent_idx) = *parent {
            children[parent_idx].push(index);
        } else {
            roots.push(index);
        }
    }

    // Iterative preorder collection followed by reverse bottom-up aggregation.
    let mut preorder = Vec::with_capacity(count);
    let mut stack = roots.clone();
    while let Some(node) = stack.pop() {
        preorder.push(node);
        for &child in &children[node] {
            stack.push(child);
        }
    }
    let mut subtree_max: Vec<u64> = entries.iter().map(|entry| entry.updated_at).collect();
    for &node in preorder.iter().rev() {
        if let Some(parent_idx) = candidate_parent[node] {
            subtree_max[parent_idx] = subtree_max[parent_idx].max(subtree_max[node]);
        }
    }

    let key = |index: usize| (std::cmp::Reverse(subtree_max[index]), index);
    roots.sort_by_key(|&index| key(index));
    for list in &mut children {
        list.sort_by_key(|&index| key(index));
    }

    // Allow up to 3 rail columns (depths 1..=4) before compacting omitted depth.
    const MAX_RAIL_COLUMNS: usize = 3;
    enum EmitFrame {
        Visit {
            node: usize,
            parent: Option<usize>,
            is_last: bool,
        },
        PopRail,
    }

    let mut order = Vec::with_capacity(count);
    let mut rows = Vec::with_capacity(count);
    let mut rails: Vec<bool> = Vec::new();
    let mut emit_stack: Vec<EmitFrame> = Vec::with_capacity(roots.len());
    for &root in roots.iter().rev() {
        emit_stack.push(EmitFrame::Visit {
            node: root,
            parent: None,
            is_last: true,
        });
    }
    while let Some(frame) = emit_stack.pop() {
        match frame {
            EmitFrame::PopRail => {
                rails.pop();
            }
            EmitFrame::Visit {
                node,
                parent,
                is_last,
            } => {
                order.push(node);
                let row = if let Some(parent_idx) = parent {
                    let depth = rails.len() + 1;
                    let mut prefix = String::new();
                    let omitted = rails.len().saturating_sub(MAX_RAIL_COLUMNS);
                    let capped_parent = if omitted > 0 {
                        for &has_more in &rails[..MAX_RAIL_COLUMNS.saturating_sub(1)] {
                            prefix.push_str(if has_more { "│  " } else { "   " });
                        }
                        prefix.push_str(&format!("…+{omitted} "));
                        Some(entries[parent_idx].id.clone())
                    } else {
                        for &has_more in &rails {
                            prefix.push_str(if has_more { "│  " } else { "   " });
                        }
                        None
                    };
                    prefix.push_str(if is_last { "└─ " } else { "├─ " });
                    SessionLineageRow {
                        prefix,
                        orphan_parent: None,
                        unverified_parent: None,
                        capped_parent,
                        depth,
                    }
                } else {
                    SessionLineageRow {
                        prefix: String::new(),
                        orphan_parent: missing_parent[node]
                            .then(|| entries[node].forked_from.clone())
                            .flatten(),
                        unverified_parent: unverified_parent[node]
                            .then(|| entries[node].forked_from.clone())
                            .flatten(),
                        capped_parent: None,
                        depth: 0,
                    }
                };
                rows.push(row);
                let child_list = &children[node];
                if !child_list.is_empty() {
                    if parent.is_some() {
                        emit_stack.push(EmitFrame::PopRail);
                        rails.push(!is_last);
                    }
                    let last_idx = child_list.len() - 1;
                    for (pos, &child) in child_list.iter().enumerate().rev() {
                        emit_stack.push(EmitFrame::Visit {
                            node: child,
                            parent: Some(node),
                            is_last: pos == last_idx,
                        });
                    }
                }
            }
        }
    }

    let mut slots: Vec<Option<kit_core::session::CatalogEntry>> =
        entries.into_iter().map(Some).collect();
    let ordered: Vec<kit_core::session::CatalogEntry> = order
        .into_iter()
        .filter_map(|index| slots[index].take())
        .collect();
    (ordered, rows)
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
mod test_support {
    use agent_client_protocol::v2::schema::RunningStateUpdate;

    use super::*;

    impl Update {
        pub(crate) fn test_text(text: String) -> Self {
            Self::AgentMessage {
                id: "test-agent".into(),
                text,
                append: true,
            }
        }

        pub(crate) fn test_thought(text: String) -> Self {
            Self::AgentThought {
                id: "test-thought".into(),
                text,
                append: true,
            }
        }
    }

    impl App {
        pub(crate) fn handle_key(&mut self, key: KeyEvent) -> Action {
            self.handle_key_at(key, Instant::now())
        }

        pub(super) fn agents(&self) -> Vec<&AgentRow> {
            self.agent_tree_rows()
                .into_iter()
                .map(|tree_row| tree_row.row)
                .collect()
        }

        pub(crate) fn push_user(&mut self, prompt: String) -> u64 {
            let id = format!("test-user-{}", self.blocks.len());
            self.apply(Update::UserMessage {
                id,
                text: prompt,
                images: Vec::new(),
                append: false,
            });
            self.apply(Update::State(StateUpdate::Running(
                RunningStateUpdate::new(),
            )));
            self.blocks.len() as u64
        }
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
    use std::{
        path::PathBuf,
        time::{Duration, Instant},
    };

    use agent_client_protocol::v2::schema::{
        AuthMethodTerminal, IdleStateUpdate, RequiresActionStateUpdate, RunningStateUpdate,
        StateUpdate, StopReason, ToolCallStatus, ToolKind,
    };
    use crossterm::event::{
        KeyCode, KeyEvent, KeyEventKind, KeyModifiers, MouseButton, MouseEvent, MouseEventKind,
    };

    use super::{
        Action, AgentPart, App, Attachment, AttachmentKind, Block, MAX_IMAGE_BASE64_BYTES,
        MAX_IMAGE_SOURCE_BYTES, MAX_RETAINED_IMAGE_SOURCE_BYTES, MessageRole, Phase,
        SessionPresentation, SubmittedPrompt, Update, UserImage, replace_image_uri_on_line,
    };
    use crate::wrap::{LinkHit, RowLinks};
    use kit_core::{events::RuntimeEvent, file_search::FileMatch};

    fn press(code: KeyCode) -> KeyEvent {
        modified_press(code, KeyModifiers::NONE)
    }

    fn modified_press(code: KeyCode, modifiers: KeyModifiers) -> KeyEvent {
        KeyEvent {
            code,
            modifiers,
            kind: KeyEventKind::Press,
            state: crossterm::event::KeyEventState::NONE,
        }
    }

    #[test]
    fn column_slice_includes_a_selected_wide_character_and_its_combining_marks() {
        assert_eq!(super::column_slice("界a", 1, 2), "界");
        assert_eq!(super::column_slice("e\u{301}x", 0, 1), "e\u{301}");
    }

    #[test]
    fn scrolling_or_dismissing_a_selection_cancels_a_pending_mouse_press() {
        let mut app = app();
        app.total_lines = 20;
        app.viewport = 5;
        app.follow = false;
        let down = MouseEvent {
            kind: MouseEventKind::Down(MouseButton::Left),
            column: 2,
            row: 2,
            modifiers: KeyModifiers::NONE,
        };

        app.handle_mouse(down);
        assert!(app.press.is_some());
        app.scroll_by(1);
        assert!(app.press.is_none());

        app.handle_mouse(down);
        app.scroll_to_bottom();
        assert!(app.press.is_none());

        app.handle_mouse(down);
        app.scroll_to_top();
        assert!(app.press.is_none());

        app.transcript_width = 10;
        app.selection = Some(super::Selection {
            anchor: (0, 0),
            head: (0, 1),
        });
        assert!(matches!(app.handle_mouse(down), Action::Redraw));
        assert!(app.selection.is_none());
        assert!(app.press.is_some());

        assert!(matches!(
            app.handle_mouse(MouseEvent {
                kind: MouseEventKind::Drag(MouseButton::Left),
                column: 3,
                ..down
            }),
            Action::Redraw
        ));
        assert!(app.selection.is_some());
        assert!(matches!(
            app.handle_mouse(MouseEvent {
                kind: MouseEventKind::Up(MouseButton::Left),
                column: 3,
                ..down
            }),
            Action::None
        ));
        assert!(app.press.is_none());
    }

    #[test]
    fn dragging_the_transcript_scrollbar_tracks_the_grabbed_thumb() {
        let mut app = app();
        // 30 lines in a 10-row view: ratatui draws a 3-row thumb on a
        // 10-row track, rows 7..10 while following the bottom.
        app.total_lines = 30;
        app.viewport = 10;
        app.transcript_width = 10;
        app.scroll = 20;
        app.transcript_bar = ratatui::layout::Rect::new(20, 0, 1, 10);
        let mouse = |kind, column, row| MouseEvent {
            kind,
            column,
            row,
            modifiers: KeyModifiers::NONE,
        };
        let down = |row| mouse(MouseEventKind::Down(MouseButton::Left), 20, row);
        let drag = |row| mouse(MouseEventKind::Drag(MouseButton::Left), 20, row);
        let up = |row| mouse(MouseEventKind::Up(MouseButton::Left), 20, row);
        assert_eq!(app.scrollbar_thumb(), (7, 3));

        // Grabbing the thumb does not move it or stop following.
        app.handle_mouse(down(7));
        assert_eq!((app.scroll, app.follow), (20, true));
        assert!(app.press.is_none());

        // The thumb follows the pointer, and a layout change mid-drag keeps it.
        app.handle_mouse(drag(3));
        assert_eq!((app.scroll, app.follow), (8, false));
        assert_eq!(app.scrollbar_thumb().0, 3);
        app.clear_transcript_interaction();
        app.handle_mouse(drag(0));
        assert_eq!(app.scroll, 0);
        assert!(matches!(app.handle_mouse(drag(0)), Action::None));

        // Leaving the bar clamps, and the last thumb row resumes following.
        app.handle_mouse(drag(40));
        assert_eq!((app.scroll, app.follow), (20, true));
        assert!(app.selection.is_none());
        assert!(matches!(app.handle_mouse(up(40)), Action::None));
        app.handle_mouse(drag(0));
        assert_eq!(app.scroll, 20);

        // A press on the track centers the thumb there.
        app.scroll = 0;
        app.follow = false;
        app.handle_mouse(down(5));
        assert_eq!(app.scrollbar_thumb().0, 4);
        assert!(!app.follow);

        // Grabbing a thumb drawn at a non-canonical offset keeps that offset.
        app.total_lines = 1010;
        app.scroll = 500;
        app.handle_mouse(down(5));
        assert!(matches!(app.handle_mouse(drag(5)), Action::None));
        assert_eq!((app.scroll, app.follow), (500, false));
        app.handle_mouse(up(5));

        // Dragging past the end snaps there even when the thumb already
        // draws on its last row.
        app.transcript_bar = ratatui::layout::Rect::new(20, 0, 1, 18);
        app.total_lines = 1000;
        app.viewport = 18;
        app.scroll = 979;
        app.handle_mouse(down(17));
        app.handle_mouse(drag(17));
        assert_eq!((app.scroll, app.follow), (979, false));
        app.handle_mouse(drag(40));
        assert_eq!((app.scroll, app.follow), (982, true));
        app.handle_mouse(up(40));
        app.transcript_bar = ratatui::layout::Rect::new(20, 0, 1, 10);
        app.viewport = 10;

        // A thumb that fills the track has nowhere to go and keeps following.
        app.total_lines = 11;
        app.scroll = 1;
        app.follow = true;
        app.handle_mouse(down(5));
        app.handle_mouse(drag(40));
        app.handle_mouse(drag(0));
        assert_eq!((app.scroll, app.follow), (1, true));

        // With the release lost, the next press off the bar selects text.
        app.handle_mouse(mouse(MouseEventKind::Down(MouseButton::Left), 2, 2));
        app.handle_mouse(mouse(MouseEventKind::Drag(MouseButton::Left), 4, 2));
        assert!(app.selection.is_some());
    }

    fn app() -> App {
        App::new(
            PathBuf::from("/tmp"),
            "openai-subscription".into(),
            "gpt-5.4".into(),
            "127.0.0.1:7331".into(),
        )
    }

    #[test]
    fn model_switch_dialog_actions_preserve_input_and_selection() {
        use kit_core::protocols::acp::model_switch::{Decision, Warning};
        for (selected, expected) in [
            (0, Some(Decision::Continue)),
            (1, Some(Decision::Compact)),
            (2, None),
        ] {
            let mut app = app();
            app.paste("unsent draft");
            let old_model = app.model.clone();
            let choice = model_choice("openrouter", "target");
            app.begin_model_switch(choice, false).unwrap();
            let pending = app.model_switch.as_mut().unwrap();
            pending.warning = Some(Warning {
                token: 1,
                guarded_tokens: "120".into(),
                target_window: 150,
            });
            pending.selected = selected;
            app.paste("must not enter composer");
            let result = app.handle_key(press(KeyCode::Enter));
            match expected {
                Some(expected) => assert!(
                    matches!(result, Action::ConfirmModelSwitch(actual) if actual == expected)
                ),
                None => assert!(app.model_switch.is_none()),
            }
            assert_eq!(app.editor.text(), "unsent draft");
            assert_eq!(app.model, old_model);
            assert!(app.blocks.is_empty());
        }
    }

    #[test]
    fn model_switch_pending_cancel_and_stale_session_do_not_reuse_operation() {
        let mut app = app();
        let first = app
            .begin_model_switch(model_choice("openrouter", "target"), false)
            .unwrap();
        assert!(
            app.begin_model_switch(model_choice("openrouter", "other"), false)
                .is_none()
        );
        assert!(matches!(
            app.handle_key(press(KeyCode::Esc)),
            Action::Cancel
        ));
        assert!(app.model_switch.as_ref().unwrap().cancelling);
        assert!(matches!(app.handle_key(press(KeyCode::Esc)), Action::None));
        app.start_session("new-session".into());
        assert!(app.model_switch.is_none());
        let next = app
            .begin_model_switch(model_choice("openrouter", "other"), false)
            .unwrap();
        assert_ne!(first, next);
    }

    #[test]
    fn model_switch_dialog_escape_cancels_without_a_request() {
        use kit_core::protocols::acp::model_switch::Warning;
        let mut app = app();
        app.begin_model_switch(model_choice("openrouter", "target"), false)
            .unwrap();
        app.model_switch.as_mut().unwrap().warning = Some(Warning {
            token: 1,
            guarded_tokens: "120".into(),
            target_window: 150,
        });
        assert!(matches!(
            app.handle_key(press(KeyCode::Esc)),
            Action::Redraw
        ));
        assert!(app.model_switch.is_none());
    }

    #[test]
    fn typed_eligible_at_opens_picker_but_paste_and_email_do_not() {
        let mut typed = app();
        let Action::SearchFiles {
            query,
            revision,
            activation,
        } = typed.handle_key(press(KeyCode::Char('@')))
        else {
            panic!("eligible @ should search");
        };
        assert_eq!(query, "");
        assert_eq!(revision, 1);
        assert_eq!(activation, revision);
        assert_eq!(typed.editor.text(), "@");
        assert!(typed.file_picker.is_some());
        typed.handle_key(press(KeyCode::Esc));
        assert_eq!(typed.editor.text(), "@");
        assert!(typed.file_picker.is_none());

        let mut pasted = app();
        pasted.paste("@src/lib.rs");
        assert!(pasted.file_picker.is_none());
        assert_eq!(pasted.editor.text(), "@src/lib.rs");

        let mut email = app();
        email.paste("name");
        assert!(matches!(
            email.handle_key(press(KeyCode::Char('@'))),
            Action::None
        ));
        assert_eq!(email.editor.text(), "name@");
        assert!(email.file_picker.is_none());
    }

    #[test]
    fn unbracketed_paste_starting_with_at_dismisses_the_picker() {
        let mut app = app();
        assert!(matches!(
            app.handle_key(press(KeyCode::Char('@'))),
            Action::SearchFiles { .. }
        ));
        app.last_key = Some(Instant::now());

        assert!(matches!(
            app.handle_key(press(KeyCode::Char('s'))),
            Action::None
        ));
        assert_eq!(app.editor.text(), "@s");
        assert!(app.file_picker.is_none());
    }

    #[test]
    fn picker_revisions_discard_stale_results_and_follow_edits() {
        let mut app = app();
        let Action::SearchFiles {
            revision: first,
            activation,
            ..
        } = app.handle_key(press(KeyCode::Char('@')))
        else {
            panic!("picker search");
        };
        app.last_key = None;
        let Action::SearchFiles {
            query,
            revision: second,
            activation: refreshed_activation,
        } = app.handle_key(press(KeyCode::Char('s')))
        else {
            panic!("updated picker search");
        };
        assert_eq!(query, "s");
        assert!(second > first);
        assert_eq!(refreshed_activation, activation);

        app.apply(Update::FileMatches {
            revision: first,
            result: Ok(vec![FileMatch {
                relative_path: "stale.rs".into(),
                match_byte_offsets: Vec::new(),
            }]),
        });
        assert!(app.file_picker.as_ref().unwrap().matches.is_empty());

        app.apply(Update::FileMatches {
            revision: second,
            result: Ok(vec![FileMatch {
                relative_path: "src/lib.rs".into(),
                match_byte_offsets: std::iter::once(0..1).collect(),
            }]),
        });
        assert_eq!(
            app.file_picker.as_ref().unwrap().matches[0].relative_path,
            "src/lib.rs"
        );

        app.last_key = None;
        let Action::SearchFiles {
            query,
            activation: backspace_activation,
            ..
        } = app.handle_key(press(KeyCode::Backspace))
        else {
            panic!("backspace picker search");
        };
        assert_eq!(query, "");
        assert_eq!(backspace_activation, activation);
    }

    #[test]
    fn picker_navigation_selects_paths_with_spaces_as_plain_prompt_text() {
        let mut app = app();
        app.paste("open ");
        let Action::SearchFiles { revision, .. } = app.handle_key(press(KeyCode::Char('@'))) else {
            panic!("picker search");
        };
        app.apply(Update::FileMatches {
            revision,
            result: Ok(vec![
                FileMatch {
                    relative_path: "first.rs".into(),
                    match_byte_offsets: Vec::new(),
                },
                FileMatch {
                    relative_path: "docs/file name.md".into(),
                    match_byte_offsets: Vec::new(),
                },
            ]),
        });
        app.last_key = Some(Instant::now());
        app.handle_key(press(KeyCode::Down));
        app.last_key = None;
        app.handle_key(press(KeyCode::Tab));
        assert_eq!(app.editor.text(), "open @docs/file name.md");
        assert!(app.file_picker.is_none());

        app.last_key = None;
        let Action::Submit { prompt, .. } = app.handle_key(press(KeyCode::Enter)) else {
            panic!("plain prompt should submit");
        };
        assert_eq!(prompt.text, "open @docs/file name.md");
    }

    #[test]
    fn picker_dismissal_and_failures_preserve_the_query() {
        let mut app = app();
        let Action::SearchFiles { revision, .. } = app.handle_key(press(KeyCode::Char('@'))) else {
            panic!("picker search");
        };
        app.apply(Update::FileMatches {
            revision,
            result: Err("index unavailable".into()),
        });
        assert_eq!(app.editor.text(), "@");
        assert!(app.file_picker.is_none());
        assert_eq!(
            app.toast_text(),
            Some("file search failed: index unavailable")
        );

        app.paste(" ");
        app.last_key = None;
        assert!(matches!(
            app.handle_key(press(KeyCode::Char('@'))),
            Action::SearchFiles { .. }
        ));
        app.handle_key(press(KeyCode::Left));
        assert_eq!(app.editor.text(), "@ @");
        assert!(app.file_picker.is_none());
    }

    #[test]
    fn modified_editor_keys_bypass_and_dismiss_the_picker() {
        let mut editing = app();
        assert!(matches!(
            editing.handle_key(press(KeyCode::Char('@'))),
            Action::SearchFiles { .. }
        ));
        editing.last_key = None;

        assert!(matches!(
            editing.handle_key(modified_press(KeyCode::Char('a'), KeyModifiers::CONTROL)),
            Action::None
        ));
        assert_eq!(editing.editor.cursor(), 0);
        assert_eq!(editing.editor.text(), "@");
        assert!(editing.file_picker.is_none());

        let mut working = app();
        assert!(matches!(
            working.handle_key(press(KeyCode::Char('@'))),
            Action::SearchFiles { .. }
        ));
        working.last_key = None;
        working.phase = Phase::Working;
        assert!(matches!(
            working.handle_key(modified_press(KeyCode::Char('c'), KeyModifiers::CONTROL)),
            Action::Cancel
        ));
        assert!(working.phase == Phase::Cancelling);
        assert!(working.file_picker.is_none());
    }

    #[test]
    fn oversized_user_image_payload_is_rejected_before_retention() {
        let encoded_too_large = "A".repeat(MAX_IMAGE_BASE64_BYTES + 1);
        assert!(UserImage::new(encoded_too_large, "image/png".into(), 0).is_none());

        let decoded_too_large = "A".repeat((MAX_IMAGE_SOURCE_BYTES + 1).div_ceil(3) * 4);
        assert!(UserImage::new(decoded_too_large, "image/png".into(), 0).is_none());
    }

    #[test]
    fn tool_images_share_user_budget_and_release_replaced_sources() {
        let mut app = app();
        let bytes = 9 * 1024 * 1024;
        let image = |byte: char| {
            UserImage::new(byte.to_string().repeat(bytes), "image/png".into(), 0).unwrap()
        };
        app.apply(Update::UserMessage {
            id: "user".into(),
            text: "[Image]".into(),
            images: vec![image('A')],
            append: false,
        });
        let patch = |images, append_output| Update::ToolPatched {
            id: "tool".into(),
            title: None,
            kind: None,
            status: None,
            script: None,
            output: Some(vec!["[Image]".into()]),
            images: Some(images),
            append_output,
            intent: None,
            backgrounded: false,
        };
        app.apply(patch(vec![image('B'), image('C'), image('D')], false));
        assert_eq!(app.retained_image_source_bytes, 3 * bytes);
        let Block::Tool(call) = &app.blocks[1] else {
            panic!("expected tool")
        };
        assert_eq!(call.images.len(), 2);
        app.apply(patch(vec![image('B')], true));
        assert_eq!(app.retained_image_source_bytes, 3 * bytes);
        app.apply(patch(vec![image('D')], false));
        assert_eq!(app.retained_image_source_bytes, 2 * bytes);
        app.apply(patch(Vec::new(), false));
        assert_eq!(app.retained_image_source_bytes, bytes);
    }

    #[test]
    fn replay_replaces_parsed_repeated_image_links_but_not_inline_code() {
        let source_uri = "file:///tmp/source.png";
        let mut text =
            format!("`[Image #1]({source_uri})` [Image #2]({source_uri}) [Image #3]({source_uri})");

        replace_image_uri_on_line(
            &mut text,
            0,
            Some(source_uri),
            Some("file:///tmp/first.png"),
        );
        replace_image_uri_on_line(
            &mut text,
            0,
            Some(source_uri),
            Some("file:///tmp/second.png"),
        );

        assert_eq!(
            text,
            format!(
                "`[Image #1]({source_uri})` [Image #2](file:///tmp/first.png) \
                 [Image #3](file:///tmp/second.png)"
            )
        );
    }

    #[test]
    fn uri_less_user_image_rewrite_only_links_generated_placeholder_lines() {
        for label in [
            "[Image #1]",
            "[Image #12]",
            "prose [Image #1]",
            "`[Image #1]`",
            "[Image #]",
            "[Image #x]",
            "[Image #1](https://example.com/image.png)",
        ] {
            let mut text = format!("before\n{label}\nafter");
            replace_image_uri_on_line(&mut text, 1, None, Some("file:///tmp/local.png"));
            let expected = if matches!(label, "[Image #1]" | "[Image #12]") {
                format!("before\n{label}(file:///tmp/local.png)\nafter")
            } else {
                format!("before\n{label}\nafter")
            };
            assert_eq!(text, expected);
        }
    }

    #[tokio::test]
    async fn exhausted_image_cache_keeps_placeholders_openable_on_demand() {
        use super::super::{BackgroundCompletion, QueuedUpdate, spawn_background_workers};
        use base64::Engine as _;
        let (completed, mut completions) = tokio::sync::mpsc::channel(1);
        let workers = spawn_background_workers(completed).unwrap();
        let mut app = app();
        let mut first_uri = None;
        for color in 0..65u8 {
            let mut png = std::io::Cursor::new(Vec::new());
            image::DynamicImage::ImageRgb8(image::RgbImage::from_pixel(
                1,
                1,
                image::Rgb([color, 0, 0]),
            ))
            .write_to(&mut png, image::ImageFormat::Png)
            .unwrap();
            let image = UserImage::new(
                base64::engine::general_purpose::STANDARD.encode(png.into_inner()),
                "image/png".into(),
                0,
            )
            .unwrap();
            assert!(
                workers
                    .try_update(QueuedUpdate::for_session(
                        0,
                        Update::UserMessage {
                            id: color.to_string(),
                            text: "[Image #1]".into(),
                            images: vec![image],
                            append: false,
                        }
                    ))
                    .is_ok()
            );
            let BackgroundCompletion::Update { queued, images } = completions.recv().await.unwrap()
            else {
                panic!("expected update");
            };
            app.apply_materialized(queued.update, images);
            if color == 0 {
                let Block::User(message) = &app.blocks[0] else {
                    panic!("user");
                };
                first_uri = app.attachment_cache.image_uri(message.images[0].key);
            }
        }
        let Block::User(last) = app.blocks.last().unwrap() else {
            panic!("user");
        };
        assert_eq!(last.text, "[Image #1]");
        let key = last.images[0].key;
        assert!(app.attachment_cache.image_uri(key).is_none());
        let mut terminal =
            ratatui::Terminal::new(ratatui::backend::TestBackend::new(60, 20)).unwrap();
        let mut runtime = super::super::image::ImageRuntime::with_picker(
            ratatui_image::picker::Picker::halfblocks(),
        );
        terminal
            .draw(|frame| super::super::ui::draw(frame, &mut app, &mut runtime))
            .unwrap();
        let (row, hit) = app
            .row_links
            .iter()
            .enumerate()
            .find_map(|(row, hits)| {
                hits.iter()
                    .find(|hit| hit.url.starts_with("kit-image:"))
                    .map(|hit| (row, hit.clone()))
            })
            .unwrap();
        let mouse = |kind| MouseEvent {
            kind,
            column: (app.transcript_left + hit.start) as u16,
            row: (app.transcript_top + row) as u16,
            modifiers: KeyModifiers::NONE,
        };
        let down = mouse(MouseEventKind::Down(MouseButton::Left));
        let up = mouse(MouseEventKind::Up(MouseButton::Left));
        app.handle_mouse(down);
        let Action::OpenUserImage(image) = app.handle_mouse(up) else {
            panic!("expected open action");
        };
        assert_eq!(image.key, key);
        assert!(
            workers
                .try_update(QueuedUpdate::for_session(0, Update::OpenUserImage(image)))
                .is_ok()
        );
        let BackgroundCompletion::Update { images, .. } = completions.recv().await.unwrap() else {
            panic!("expected open completion");
        };
        // Exercise the real ownership handoff without launching an external viewer.
        let opened = app
            .attachment_cache
            .retain_opened(images.into_iter().next().unwrap())
            .unwrap();
        let opened = url::Url::parse(&opened).unwrap().to_file_path().unwrap();
        assert!(opened.exists());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                opened.metadata().unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
        let first = url::Url::parse(&first_uri.unwrap())
            .unwrap()
            .to_file_path()
            .unwrap();
        assert!(first.exists(), "overflow opens must not evict stable links");
        // Real translation + worker + app + mouse routing for two distinct
        // overflow images on one line, including reverse image-block order.
        use agent_client_protocol::v2::schema::{ContentBlock, ImageContent, TextContent};
        let mut opened_uris = Vec::new();
        for append in [false, true] {
            let id = format!("inline-{append}");
            if append {
                app.apply(Update::UserMessage {
                    id: id.clone(),
                    text: "prefix".into(),
                    images: vec![],
                    append: false,
                });
            }
            let mut expected = Vec::new();
            for color in [66, 67] {
                let mut png = std::io::Cursor::new(Vec::new());
                image::DynamicImage::ImageRgb8(image::RgbImage::from_pixel(
                    1,
                    1,
                    image::Rgb([color, 0, 0]),
                ))
                .write_to(&mut png, image::ImageFormat::Png)
                .unwrap();
                expected.push(png.into_inner());
            }
            let content_image = |index: usize| {
                let mut image = ImageContent::new(
                    base64::engine::general_purpose::STANDARD.encode(&expected[index]),
                    "image/png",
                );
                image.uri = Some(format!("file:///stale-{index}.png"));
                ContentBlock::Image(image)
            };
            let (text, images) = super::super::user_message_of(vec![
                ContentBlock::Text(TextContent::new(
                    "Please inspect [Image #1](file:///stale-0.png) [Image #2](file:///stale-1.png) trailing [other](https://example.com)",
                )),
                content_image(1),
                content_image(0),
            ]);
            let target = images[0].open_target();
            let text = format!("{text}\n[forged]({target})\n[Image #99]({target})");
            assert!(
                workers
                    .try_update(QueuedUpdate::for_session(
                        0,
                        Update::UserMessage {
                            id,
                            text,
                            images,
                            append,
                        }
                    ))
                    .is_ok()
            );
            let BackgroundCompletion::Update { queued, images } = completions.recv().await.unwrap()
            else {
                panic!("expected translated update");
            };
            app.apply_materialized(queued.update, images);
            terminal
                .draw(|frame| super::super::ui::draw(frame, &mut app, &mut runtime))
                .unwrap();
            let hits = app
                .row_links
                .iter()
                .enumerate()
                .flat_map(|(row, hits)| {
                    hits.iter()
                        .filter(|hit| hit.url.starts_with("kit-image:"))
                        .map(move |hit| (row, hit.clone()))
                })
                .collect::<Vec<_>>();
            // Older overflow labels may remain visible: select this message's keys.
            let Block::User(message) = app.blocks.last().unwrap() else {
                panic!("user");
            };
            let targets = message
                .images
                .iter()
                .map(UserImage::open_target)
                .collect::<Vec<_>>();
            let hits = hits
                .into_iter()
                .filter(|(_, hit)| targets.contains(&hit.url))
                .collect::<Vec<_>>();
            assert!(
                app.row_links
                    .iter()
                    .flatten()
                    .any(|hit| hit.url == "https://example.com")
            );
            if append {
                // Replayed keys were retained by the earlier opens: they render
                // as stable file links, and the worker's fresh files are not
                // admitted a second time.
                assert!(hits.is_empty(), "opened keys must not stay kit-image");
                let mut linked = message
                    .images
                    .iter()
                    .map(|image| app.attachment_cache.image_uri(image.key).unwrap())
                    .collect::<Vec<_>>();
                linked.sort();
                let mut expected_uris = opened_uris.clone();
                expected_uris.sort();
                assert_eq!(linked, expected_uris);
                for uri in &opened_uris {
                    assert!(app.row_links.iter().flatten().any(|hit| &hit.url == uri));
                }
                continue;
            }
            assert_eq!(
                hits.len(),
                2,
                "forged internal Markdown must not create hits"
            );
            for ((row, hit), bytes) in hits.into_iter().zip(&expected) {
                let mouse = |kind| MouseEvent {
                    kind,
                    column: (app.transcript_left + hit.start) as u16,
                    row: (app.transcript_top + row) as u16,
                    modifiers: KeyModifiers::NONE,
                };
                let down = mouse(MouseEventKind::Down(MouseButton::Left));
                let up = mouse(MouseEventKind::Up(MouseButton::Left));
                app.handle_mouse(down);
                let Action::OpenUserImage(image) = app.handle_mouse(up) else {
                    panic!("image action");
                };
                assert_eq!(
                    base64::engine::general_purpose::STANDARD
                        .decode(&image.data)
                        .unwrap(),
                    *bytes
                );
                assert!(
                    workers
                        .try_update(QueuedUpdate::for_session(0, Update::OpenUserImage(image)))
                        .is_ok()
                );
                let BackgroundCompletion::Update { images, .. } = completions.recv().await.unwrap()
                else {
                    panic!("open");
                };
                let uri = app
                    .attachment_cache
                    .retain_opened(images.into_iter().next().unwrap())
                    .unwrap();
                let path = url::Url::parse(&uri).unwrap().to_file_path().unwrap();
                assert_eq!(std::fs::read(path).unwrap(), *bytes);
                opened_uris.push(uri);
            }
            for label in ["[forged]", "#99]"] {
                let buffer = terminal.backend().buffer();
                let (row, column) = (app.transcript_top..app.transcript_top + app.viewport)
                    .find_map(|row| {
                        let text = (0..buffer.area.width)
                            .map(|column| buffer[(column, row as u16)].symbol())
                            .collect::<String>();
                        text.find(label).map(|column| (row, column))
                    })
                    .expect("forged label fragment is visible");
                let mouse = |kind| MouseEvent {
                    kind,
                    column: column as u16,
                    row: row as u16,
                    modifiers: KeyModifiers::NONE,
                };
                app.handle_mouse(mouse(MouseEventKind::Down(MouseButton::Left)));
                assert!(matches!(
                    app.handle_mouse(mouse(MouseEventKind::Up(MouseButton::Left))),
                    Action::None
                ));
            }
            // Remove only the test transcript so duplicate keys in the next case
            // cannot inflate visible hit counts; retain the exhausted real cache.
            app.blocks.clear();
            app.message_blocks.clear();
        }
        app.start_session("next".into());
        assert!(!opened.exists());
        assert!(!first.exists());
    }

    #[test]
    fn exhausted_open_pool_reports_actionable_notice_without_launching() {
        use base64::Engine as _;
        let mut app = app();
        for color in 0..=64 {
            let mut png = std::io::Cursor::new(Vec::new());
            image::DynamicImage::ImageRgb8(image::RgbImage::from_pixel(
                1,
                1,
                image::Rgb([color, 0, 0]),
            ))
            .write_to(&mut png, image::ImageFormat::Png)
            .unwrap();
            let image = UserImage::new(
                base64::engine::general_purpose::STANDARD.encode(png.into_inner()),
                "image/png".into(),
                0,
            )
            .unwrap();
            let materialized = super::super::attachment::materialize_image(
                image.key,
                &image.data,
                &image.mime_type,
                usize::MAX,
            )
            .unwrap();
            if color < 64 {
                app.attachment_cache.retain_opened(materialized).unwrap();
            } else {
                // Admission failure takes the real completion path, which must
                // report the refusal rather than launch an unowned path.
                app.apply_materialized(Update::OpenUserImage(image), vec![materialized]);
                assert_eq!(
                    app.toast_text(),
                    Some("image open limit reached; start a new session to open more images",)
                );
            }
        }
    }

    #[test]
    fn replayed_native_image_links_are_reused_and_live_for_the_session() {
        use base64::Engine as _;
        let mut png = std::io::Cursor::new(Vec::new());
        ::image::DynamicImage::new_rgb8(1, 1)
            .write_to(&mut png, ::image::ImageFormat::Png)
            .unwrap();
        let encoded = base64::engine::general_purpose::STANDARD.encode(png.into_inner());
        let replay = |id: &str, stale: &str| Update::UserMessage {
            id: id.into(),
            text: format!("[reference]({stale}) [Image]({stale})"),
            images: vec![
                UserImage::with_source(encoded.clone(), "image/png".into(), 0, Some(stale.into()))
                    .unwrap(),
            ],
            append: false,
        };
        let linked_path = |app: &App, index: usize| {
            let Block::User(message) = &app.blocks[index] else {
                panic!("expected user message");
            };
            let uri = message
                .text
                .rsplit_once("](")
                .and_then(|(_, target)| target.strip_suffix(')'))
                .unwrap();
            url::Url::parse(uri).unwrap().to_file_path().unwrap()
        };

        let prepared = || {
            let image = UserImage::new(encoded.clone(), "image/png".into(), 0).unwrap();
            super::super::attachment::materialize_image(
                image.key,
                &image.data,
                &image.mime_type,
                10 * 1024 * 1024,
            )
            .unwrap()
        };
        let mut app = app();
        app.apply_materialized(
            replay("one", "file:///tmp/deleted-one.png"),
            vec![prepared()],
        );
        let first = linked_path(&app, 0);
        assert!(first.exists());
        assert!(matches!(&app.blocks[0], Block::User(message)
            if message.text.starts_with("[reference](file:///tmp/deleted-one.png)")));
        app.apply_materialized(
            replay("two", "file:///tmp/deleted-two.png"),
            vec![prepared()],
        );
        let second = linked_path(&app, 1);
        assert_eq!(second, first, "equal image content should reuse one file");

        app.start_session("replacement".into());
        assert!(
            !first.exists(),
            "session switch should release native links"
        );
    }

    #[test]
    fn unavailable_replayed_native_image_is_not_left_as_a_dead_link() {
        let mut app = app();
        app.apply(Update::UserMessage {
            id: "bad".into(),
            text: "[Image](file:///tmp/deleted.png)".into(),
            images: vec![
                UserImage::with_source(
                    "not base64".into(),
                    "image/png".into(),
                    0,
                    Some("file:///tmp/deleted.png".into()),
                )
                .unwrap(),
            ],
            append: false,
        });
        assert!(matches!(
            app.blocks.first(),
            Some(Block::User(message)) if message.text == "[Image]"
        ));
    }

    #[test]
    fn retained_user_image_sources_have_an_aggregate_bound() {
        let source_bytes = 9 * 1024 * 1024;
        let mut app = app();
        for index in 0..4 {
            let image = UserImage::new("A".repeat(source_bytes), "image/png".into(), 0)
                .expect("source is within the per-image limit");
            app.apply(Update::UserMessage {
                id: format!("image-{index}"),
                text: format!("[Image #{index}]"),
                images: vec![image],
                append: false,
            });
        }

        assert_eq!(
            app.toast_text(),
            Some("image source limit reached; start a new session to retain more images")
        );
        assert_eq!(app.retained_image_source_bytes, source_bytes * 3);
        assert!(app.retained_image_source_bytes <= MAX_RETAINED_IMAGE_SOURCE_BYTES);
        assert!(matches!(
            app.blocks.last(),
            Some(Block::User(message)) if message.images.is_empty()
        ));

        // Later refusals stay quiet so the notice cannot clobber other toasts.
        app.toast("copied resume command");
        let image = UserImage::new("A".repeat(source_bytes), "image/png".into(), 0).unwrap();
        app.apply(Update::UserMessage {
            id: "image-4".into(),
            text: "[Image #4]".into(),
            images: vec![image],
            append: false,
        });
        assert_eq!(app.toast_text(), Some("copied resume command"));

        // A fresh session notifies again.
        app.start_session("next".into());
        app.toast = None;
        for index in 0..4 {
            let image = UserImage::new("A".repeat(source_bytes), "image/png".into(), 0).unwrap();
            app.apply(Update::UserMessage {
                id: format!("next-{index}"),
                text: format!("[Image #{index}]"),
                images: vec![image],
                append: false,
            });
        }
        assert_eq!(
            app.toast_text(),
            Some("image source limit reached; start a new session to retain more images")
        );
    }

    fn compose(app: &mut App, script: &str) {
        app.apply(Update::ToolStarted {
            id: "call-1".into(),
            title: "compose".into(),
            kind: ToolKind::Other,
            script: Some(script.into()),
            backgrounded: false,
        });
    }

    #[test]
    fn surfaces_compaction_lifecycle_without_a_tool_call() {
        let mut app = app();
        app.push_user("continue".into());
        app.usage = Some(super::ContextUsage {
            used: 80,
            size: 100,
        });
        app.apply(Update::Runtime(RuntimeEvent::CompactionStarted));
        assert!(app.compacting);

        app.apply(Update::Runtime(RuntimeEvent::CompactionFinished {
            reason: "TokenThreshold".into(),
            ok: true,
            compacted: true,
            millis: 12,
        }));
        assert!(!app.compacting);
        assert!(app.usage.is_none());
        assert!(matches!(
            app.blocks.last(),
            Some(Block::Compacted { reason, millis: 12 }) if reason == "TokenThreshold"
        ));
    }

    #[test]
    fn switching_sessions_clears_the_process_local_agent_roster() {
        use kit_core::events::{GenerationOutcome, SubagentStatus};
        use ratatui::layout::Rect;

        let mut app = app();
        app.apply_runtime_at(
            agent_event(
                "stale",
                "Scout",
                SubagentStatus::Idle,
                Some(GenerationOutcome::Success),
                1,
                None,
                (10, 20, Some(30)),
            ),
            100,
        );
        app.cleaned_agent_ids.insert("cleaned".into());
        app.cleaned_agent_ancestors.insert("ancestor".into());
        app.set_agents_viewport(Rect::new(20, 5, 10, 4), 2);

        assert!(!app.agents.is_empty());
        assert!(!app.agent_versions.is_empty());
        assert!(!app.cleaned_agent_ids.is_empty());
        assert!(!app.cleaned_agent_ancestors.is_empty());

        app.start_session("replacement".into());

        assert!(app.agents.is_empty());
        assert!(app.agent_versions.is_empty());
        assert!(app.cleaned_agent_ids.is_empty());
        assert!(app.cleaned_agent_ancestors.is_empty());
        assert_eq!(app.agents_scroll, 0);
        assert_eq!(app.agents_viewport, 0);
        assert_eq!(app.agents_area, Rect::default());
    }

    #[test]
    fn turn_end_clears_compaction_state() {
        let mut app = app();
        app.compacting = true;
        app.apply(Update::State(StateUpdate::Running(
            RunningStateUpdate::new(),
        )));
        app.apply(Update::State(StateUpdate::Idle(
            IdleStateUpdate::new().stop_reason(StopReason::EndTurn),
        )));
        assert!(!app.compacting);
    }

    #[test]
    fn closes_running_calls_when_the_turn_ends() {
        let mut app = app();
        compose(&mut app, "a = shell({ command: \"ls\" })\nreturn a");
        app.apply(Update::State(StateUpdate::Running(
            RunningStateUpdate::new(),
        )));
        app.apply(Update::State(StateUpdate::Idle(
            IdleStateUpdate::new().stop_reason(StopReason::EndTurn),
        )));
        let call = app
            .blocks
            .iter()
            .rev()
            .find_map(|block| match block {
                Block::Tool(call) => Some(call),
                _ => None,
            })
            .expect("tool block");
        assert_eq!(call.status, ToolCallStatus::Completed);
        assert!(!call.expanded);
        assert!(!app.working());
    }

    #[test]
    fn abnormal_idle_reasons_fail_unresolved_foreground_tools() {
        for (reason, expected_notice) in [
            (StopReason::Cancelled, "turn interrupted"),
            (
                StopReason::MaxTokens,
                "turn stopped: maximum token limit reached",
            ),
            (
                StopReason::MaxTurnRequests,
                "turn stopped: maximum turn-request limit reached",
            ),
            (StopReason::Refusal, "turn refused"),
            (
                StopReason::Error(agent_client_protocol::v2::schema::ErrorStopReason::new()),
                "turn failed",
            ),
            (
                StopReason::Other(agent_client_protocol::v2::schema::OtherStopReason::new(
                    "custom",
                    Default::default(),
                )),
                "turn stopped: custom",
            ),
        ] {
            let mut app = app();
            compose(&mut app, "a = shell({ command: \"ls\" })\nreturn a");
            app.apply(Update::State(StateUpdate::Running(
                RunningStateUpdate::new(),
            )));
            app.apply(Update::State(StateUpdate::Idle(
                IdleStateUpdate::new().stop_reason(reason),
            )));

            let notice = app
                .blocks
                .iter()
                .rev()
                .find_map(|block| match block {
                    Block::Notice(notice) => Some(notice),
                    _ => None,
                })
                .expect("terminal notice");
            assert_eq!(notice, expected_notice);
            let call = app
                .blocks
                .iter()
                .find_map(|block| match block {
                    Block::Tool(call) => Some(call),
                    _ => None,
                })
                .expect("tool call");
            assert_eq!(call.status, ToolCallStatus::Failed);
        }
    }

    #[test]
    fn transcript_and_tool_activity_do_not_drive_foreground_lifecycle() {
        let mut app = app();
        app.apply(Update::UserMessage {
            id: "user".into(),
            text: "hello".into(),
            images: Vec::new(),
            append: false,
        });
        compose(&mut app, "return 1");
        app.apply(Update::AgentMessage {
            id: "agent".into(),
            text: "hello".into(),
            append: false,
        });
        assert!(!app.working());
        assert!(app.turn_started.is_none());

        app.apply(Update::State(StateUpdate::Running(
            RunningStateUpdate::new(),
        )));
        let started = app.turn_started;
        app.apply(Update::ToolPatched {
            id: "call-1".into(),
            title: None,
            kind: None,
            status: Some(ToolCallStatus::Completed),
            script: None,
            output: None,
            images: None,
            append_output: false,
            intent: None,
            backgrounded: false,
        });
        assert!(app.working());
        assert_eq!(app.turn_started, started);
        app.apply(Update::State(StateUpdate::Idle(
            IdleStateUpdate::new().stop_reason(StopReason::EndTurn),
        )));
        app.apply(Update::AgentMessage {
            id: "late".into(),
            text: "background result".into(),
            append: false,
        });
        compose(&mut app, "return 2");
        assert!(!app.working());
        assert!(app.turn_started.is_none());
    }

    #[test]
    fn requires_action_preserves_the_running_turn_timer() {
        let mut app = app();
        app.apply(Update::State(StateUpdate::Running(
            RunningStateUpdate::new(),
        )));
        let started = app.turn_started;
        app.apply(Update::State(StateUpdate::RequiresAction(
            RequiresActionStateUpdate::new(),
        )));
        assert!(app.phase == Phase::Blocked);
        assert_eq!(app.turn_started, started);
        app.apply(Update::State(StateUpdate::Running(
            RunningStateUpdate::new(),
        )));
        assert!(app.phase == Phase::Working);
        assert_eq!(app.turn_started, started);
    }

    #[test]
    fn cancellation_request_does_not_override_the_actual_stop_reason() {
        let mut app = app();
        app.apply(Update::State(StateUpdate::Running(
            RunningStateUpdate::new(),
        )));
        let started = app.turn_started;
        assert!(matches!(app.request_cancel(), Action::Cancel));
        assert_eq!(app.turn_started, started);
        app.apply(Update::State(StateUpdate::Idle(
            IdleStateUpdate::new().stop_reason(StopReason::EndTurn),
        )));
        assert!(!app.working());
        assert!(app.turn_started.is_none());
        assert!(
            !app.blocks
                .iter()
                .any(|block| matches!(block, Block::Notice(text) if text == "turn interrupted"))
        );
    }

    #[test]
    fn duplicate_state_updates_are_idempotent() {
        let mut app = app();
        app.apply(Update::State(StateUpdate::Running(
            RunningStateUpdate::new(),
        )));
        let started = app.turn_started;
        app.apply(Update::State(StateUpdate::Running(
            RunningStateUpdate::new(),
        )));
        assert_eq!(app.turn_started, started);
        app.apply(Update::State(StateUpdate::Idle(
            IdleStateUpdate::new().stop_reason(StopReason::EndTurn),
        )));
        app.apply(Update::State(StateUpdate::Idle(
            IdleStateUpdate::new().stop_reason(StopReason::EndTurn),
        )));
        assert!(!app.working());
        assert!(app.turn_started.is_none());
        assert_eq!(
            app.blocks
                .iter()
                .filter(|block| matches!(block, Block::TurnDuration { .. }))
                .count(),
            1
        );
    }

    #[test]
    fn replay_terminal_only_tool_keeps_start_and_duration_unknown() {
        let base = Instant::now();
        for status in [ToolCallStatus::Completed, ToolCallStatus::Failed] {
            let mut app = app();
            app.apply_at(
                Update::AgentThought {
                    id: "thought".into(),
                    text: "reasoning".into(),
                    append: false,
                },
                Some(base),
            );
            app.apply_at(
                Update::ToolPatched {
                    id: "tool".into(),
                    title: Some("shell".into()),
                    kind: None,
                    status: Some(status.clone()),
                    script: None,
                    output: None,
                    images: None,
                    append_output: false,
                    intent: None,
                    backgrounded: false,
                },
                Some(base + Duration::from_secs(7)),
            );
            let call = app.tool_call("tool").unwrap();
            assert_eq!(call.status, status);
            assert_eq!(call.started, None);
            assert_eq!(call.finished, Some(base + Duration::from_secs(7)));
            assert_eq!(call.elapsed_at(base + Duration::from_secs(40)), None);
            assert!(app.blocks.iter().any(|block| matches!(
                block,
                Block::Thought {
                    millis: Some(7_000),
                    closed: true,
                    ..
                }
            )));
        }
    }

    #[test]
    fn replay_incomplete_stops_clocks_without_fabricating_outcomes() {
        let base = Instant::now();
        let mut app = app();
        app.apply_at(
            Update::State(StateUpdate::Running(RunningStateUpdate::new())),
            Some(base),
        );
        app.apply_at(
            Update::ToolStarted {
                id: "tool".into(),
                title: "shell".into(),
                kind: ToolKind::Other,
                script: None,
                backgrounded: false,
            },
            Some(base),
        );
        app.apply_at(
            Update::AgentThought {
                id: "thought".into(),
                text: "reasoning".into(),
                append: false,
            },
            Some(base),
        );
        let call = app.tool_call("tool").unwrap();
        assert_eq!(call.elapsed_at(base + Duration::from_secs(4)), Some(4_000));
        assert_eq!(call.elapsed_at(base - Duration::from_secs(1)), None);
        assert_eq!(
            super::observed_duration(Some(base), Some(base - Duration::from_secs(1))),
            None
        );

        app.finish_replay_incomplete();
        let call = app.tool_call("tool").unwrap();
        assert_eq!(call.status, ToolCallStatus::Pending);
        assert_eq!(call.started, Some(base));
        assert_eq!(call.finished, None);
        assert_eq!(call.elapsed_at(base + Duration::from_secs(40)), None);
        assert!(call.timing_closed);
        assert!(!app.working());
        assert_eq!(app.elapsed(), None);
        assert!(app.blocks.iter().any(|block| matches!(
            block,
            Block::Thought {
                millis: None,
                closed: true,
                ..
            }
        )));
        assert!(matches!(
            app.blocks.last(),
            Some(Block::TurnDuration {
                since_prompt: None,
                ..
            })
        ));
        assert!(app.transcript_dynamic.is_empty());
        let count = app.blocks.len();
        app.finish_replay_incomplete();
        assert_eq!(app.blocks.len(), count);

        // Real terminal evidence may arrive later without losing the known start.
        app.apply_at(
            Update::ToolPatched {
                id: "tool".into(),
                title: None,
                kind: None,
                status: Some(ToolCallStatus::Completed),
                script: None,
                output: None,
                images: None,
                append_output: false,
                intent: None,
                backgrounded: false,
            },
            Some(base + Duration::from_secs(7)),
        );
        assert_eq!(app.tool_call("tool").unwrap().elapsed(), Some(7_000));
    }

    #[test]
    fn replay_timing_uses_original_boundaries_and_preserves_unknowns() {
        let base = Instant::now() - Duration::from_secs(600);
        for (start, end, expected) in [
            (Some(base), Some(base + Duration::from_secs(7)), Some(7_000)),
            (None, Some(base + Duration::from_secs(7)), None),
            (Some(base), None, None),
            (None, None, None),
            (Some(base), Some(base - Duration::from_secs(1)), None),
        ] {
            let mut app = app();
            app.apply_at(
                Update::UserMessage {
                    id: "prompt".into(),
                    text: "hello".into(),
                    images: vec![],
                    append: false,
                },
                start,
            );
            app.apply_at(
                Update::State(StateUpdate::Running(RunningStateUpdate::new())),
                start,
            );
            app.apply_at(
                Update::AgentThought {
                    id: "thought".into(),
                    text: "reasoning".into(),
                    append: false,
                },
                start,
            );
            app.apply_at(
                Update::ToolStarted {
                    id: "tool".into(),
                    title: "shell".into(),
                    kind: ToolKind::Other,
                    script: None,
                    backgrounded: false,
                },
                start,
            );
            app.apply_at(
                Update::State(StateUpdate::Idle(IdleStateUpdate::new())),
                end,
            );
            assert_eq!(app.tool_call("tool").unwrap().elapsed(), expected);
            assert!(
                matches!(app.blocks.last(), Some(Block::TurnDuration { since_prompt, .. }) if *since_prompt == expected)
            );
            // Reasoning closes when the tool starts, at the original observation time.
            assert!(app.blocks.iter().any(|block| matches!(block,
                Block::Thought { millis, closed: true, .. } if *millis == start.map(|_| 0))));
        }
    }

    #[test]
    fn replay_reasoning_and_prompt_have_independent_original_boundaries() {
        let base = Instant::now() - Duration::from_secs(600);
        let mut app = app();
        app.apply_at(
            Update::UserMessage {
                id: "prompt".into(),
                text: "hello".into(),
                images: vec![],
                append: false,
            },
            Some(base),
        );
        app.apply_at(
            Update::State(StateUpdate::Running(RunningStateUpdate::new())),
            Some(base + Duration::from_secs(2)),
        );
        app.apply_at(
            Update::AgentThought {
                id: "thought".into(),
                text: "reasoning".into(),
                append: false,
            },
            Some(base + Duration::from_secs(3)),
        );
        app.apply_at(
            Update::State(StateUpdate::Idle(IdleStateUpdate::new())),
            Some(base + Duration::from_secs(9)),
        );
        assert!(app.blocks.iter().any(|block| matches!(
            block,
            Block::Thought {
                millis: Some(6_000),
                closed: true,
                ..
            }
        )));
        assert!(matches!(
            app.blocks.last(),
            Some(Block::TurnDuration {
                since_prompt: Some(9_000),
                ..
            })
        ));
    }

    #[test]
    fn completed_turn_duration_is_recorded_at_the_end() {
        let mut app = app();
        app.push_user("hello".into());
        app.turn_started = Some(Instant::now() - Duration::from_secs(65));
        app.prompt_started = app.turn_started;

        app.apply(Update::State(StateUpdate::Idle(
            IdleStateUpdate::new().stop_reason(StopReason::EndTurn),
        )));

        assert!(matches!(
            app.blocks.last(),
            Some(Block::TurnDuration { since_prompt, .. }) if since_prompt.is_some_and(|ms| ms >= 65_000)
        ));
    }

    #[test]
    fn autonomous_turn_is_visible_and_cancellable() {
        let mut app = app();

        app.apply(Update::State(StateUpdate::Running(
            RunningStateUpdate::new(),
        )));

        assert!(app.working());
        assert!(matches!(app.request_cancel(), Action::Cancel));
        assert!(app.phase == Phase::Cancelling);

        app.apply(Update::State(StateUpdate::Idle(
            IdleStateUpdate::new().stop_reason(StopReason::Cancelled),
        )));

        assert!(!app.working());
        assert!(matches!(
            app.blocks.as_slice(),
            [.., Block::Notice(text), Block::TurnDuration { .. }] if text == "turn interrupted"
        ));
    }

    #[test]
    fn background_calls_remain_running_after_the_turn_ends() {
        let mut app = app();
        app.apply(Update::ToolStarted {
            id: "background-1".into(),
            title: "compose".into(),
            kind: ToolKind::Other,
            script: Some("return shell({ command: \"sleep 1\" })".into()),
            backgrounded: true,
        });
        app.apply(Update::ToolStarted {
            id: "background-2".into(),
            title: "compose".into(),
            kind: ToolKind::Other,
            script: Some("return shell({ command: \"sleep 2\" })".into()),
            backgrounded: true,
        });

        app.apply(Update::State(StateUpdate::Idle(
            IdleStateUpdate::new().stop_reason(StopReason::EndTurn),
        )));

        let running = app
            .blocks
            .iter()
            .filter(|block| matches!(block, Block::Tool(call) if call.running()))
            .count();
        assert_eq!(running, 2);
        assert_eq!(
            app.focus_call().map(|call| call.id.as_str()),
            Some("background-2")
        );
        assert!(!app.working());
    }

    #[test]
    fn background_programs_are_tracked_across_turns_until_their_result_lands() {
        let mut app = app();
        app.push_user("start".into());
        app.apply(Update::State(StateUpdate::Running(
            RunningStateUpdate::new(),
        )));
        app.apply(Update::ToolStarted {
            id: "background".into(),
            title: "compose".into(),
            kind: ToolKind::Other,
            script: Some("return 1".into()),
            backgrounded: true,
        });
        app.apply(Update::State(StateUpdate::Idle(
            IdleStateUpdate::new().stop_reason(StopReason::EndTurn),
        )));
        assert!(matches!(
            app.blocks.last(),
            Some(Block::TurnDuration { background: 1, .. })
        ));

        app.push_user("meanwhile".into());
        app.apply(Update::State(StateUpdate::Running(
            RunningStateUpdate::new(),
        )));
        app.apply(Update::State(StateUpdate::Idle(
            IdleStateUpdate::new().stop_reason(StopReason::EndTurn),
        )));
        assert!(matches!(
            app.blocks.last(),
            Some(Block::TurnDuration { background: 1, since_prompt, .. }) if since_prompt.is_some_and(|ms| ms < 5_000)
        ));

        app.apply(Update::ToolPatched {
            id: "background".into(),
            title: None,
            kind: None,
            status: Some(ToolCallStatus::Completed),
            script: None,
            output: Some(vec!["done".into()]),
            images: None,
            append_output: false,
            intent: None,
            backgrounded: true,
        });
        assert!(matches!(
            app.blocks.last(),
            Some(Block::BackgroundResult { failed: false, .. })
        ));

        assert!(app.background_calls().is_empty());
    }

    #[test]
    fn command_b_detaches_the_newest_running_foreground_compose_only() {
        let mut app = app();
        for (id, title, backgrounded) in [
            ("older", "compose", false),
            ("other", "shell", false),
            ("newest", "compose", false),
            ("background", "compose", true),
        ] {
            app.apply(Update::ToolStarted {
                id: id.into(),
                title: title.into(),
                kind: ToolKind::Other,
                script: None,
                backgrounded,
            });
        }

        let action = app.handle_key(modified_press(KeyCode::Char('b'), KeyModifiers::SUPER));
        assert!(matches!(action, Action::DetachCompose(id) if id == "newest"));
        assert!(matches!(
            app.handle_key(modified_press(KeyCode::Char('b'), KeyModifiers::CONTROL)),
            Action::None
        ));
    }

    #[test]
    fn command_b_reports_when_no_foreground_compose_is_running() {
        let mut app = app();

        assert!(matches!(
            app.handle_key(modified_press(KeyCode::Char('b'), KeyModifiers::SUPER)),
            Action::None
        ));
        assert_eq!(
            app.toast_text(),
            Some("no foreground compose call is running")
        );
    }

    #[test]
    fn control_k_kills_the_focused_background_call() {
        let mut app = app();
        app.apply(Update::ToolStarted {
            id: "background".into(),
            title: "compose".into(),
            kind: ToolKind::Other,
            script: Some("return 1".into()),
            backgrounded: true,
        });
        let action = app.handle_key(modified_press(KeyCode::Char('k'), KeyModifiers::CONTROL));

        assert!(matches!(
            action,
            Action::CancelBackground(id) if id == "background"
        ));
    }

    #[test]
    fn a_paste_becomes_prompt_text_rather_than_a_send() {
        let mut app = app();
        app.paste("first line\nsecond line");
        assert_eq!(app.editor.text(), "first line\nsecond line");
        assert_eq!(app.toast_text(), Some("pasted 2 lines"));
    }

    #[test]
    fn a_return_inside_a_key_burst_breaks_the_line() {
        let mut app = app();
        app.paste("first line");
        app.last_key = Some(Instant::now());
        assert!(matches!(
            app.handle_key(press(KeyCode::Enter)),
            Action::None
        ));
        assert_eq!(app.editor.text(), "first line\n");
    }

    #[test]
    fn deleting_an_attachment_placeholder_omits_it_from_submission() {
        let mut app = app();
        app.attach(
            PathBuf::from("/tmp/image.png"),
            "image/png",
            AttachmentKind::Image,
            3,
        );
        app.editor.submit();
        app.paste("describe without it");
        app.last_key = Some(Instant::now() - Duration::from_millis(500));

        let Action::Submit { prompt, .. } = app.handle_key(press(KeyCode::Enter)) else {
            panic!("expected the prompt to be sent");
        };

        assert!(prompt.attachments.is_empty());
    }

    #[test]
    fn attachment_placeholders_are_deleted_atomically_from_the_requested_direction() {
        for (key, offset) in [
            (KeyCode::Delete, 0),
            (KeyCode::Delete, "[Image #1]".len() / 2),
            (KeyCode::Backspace, "[Image #1]".len() / 2),
            (KeyCode::Backspace, "[Image #1] ".len()),
        ] {
            let mut app = app();
            app.paste("left");
            app.attach(
                PathBuf::from("/tmp/media"),
                "image/png",
                AttachmentKind::Image,
                3,
            );
            app.paste("right");

            let cursor = "left ".len() + offset;
            while app.editor.cursor() > cursor {
                assert!(matches!(app.handle_key(press(KeyCode::Left)), Action::None));
            }
            assert!(matches!(app.handle_key(press(key)), Action::None));

            assert_eq!(app.editor.text(), "left right");
            assert!(app.attachments.is_empty());
        }
    }

    #[test]
    fn attachment_deletion_does_not_cross_the_opposite_boundary() {
        let mut app = app();
        app.attach(
            PathBuf::from("/tmp/image.png"),
            "image/png",
            AttachmentKind::Image,
            3,
        );
        app.handle_key(press(KeyCode::Delete));
        assert_eq!(app.editor.text(), "[Image #1] ");

        while app.editor.cursor() > 0 {
            app.handle_key(press(KeyCode::Left));
        }
        app.handle_key(press(KeyCode::Backspace));
        assert_eq!(app.editor.text(), "[Image #1] ");
        assert_eq!(app.attachments.len(), 1);
    }

    #[test]
    fn modified_deletion_never_leaves_a_partial_attachment_placeholder() {
        let mut app = app();
        app.paste("left");
        app.attach(
            PathBuf::from("/tmp/image.png"),
            "image/png",
            AttachmentKind::Image,
            3,
        );
        app.paste("right");
        while app.editor.cursor() > "left [Image".len() {
            app.handle_key(press(KeyCode::Left));
        }

        app.handle_key(KeyEvent::new(KeyCode::Backspace, KeyModifiers::CONTROL));

        assert!(!app.editor.text().contains("[Image"));
        assert!(!app.editor.text().contains("#1]"));
        assert!(app.attachments.is_empty());
    }

    #[test]
    fn line_start_deletion_keys_continue_through_newlines() {
        for key in [
            modified_press(KeyCode::Backspace, KeyModifiers::SUPER),
            modified_press(KeyCode::Char('u'), KeyModifiers::CONTROL),
        ] {
            let mut app = app();
            app.paste("first\nsecond");
            for expected in ["first\n", "first", "", ""] {
                app.handle_key(key);
                assert_eq!(app.editor.text(), expected);
                assert_eq!(app.editor.cursor(), expected.len());
            }
        }
    }

    #[test]
    fn attachment_placeholder_includes_a_separator_before_following_text() {
        let mut app = app();
        app.attach(
            PathBuf::from("/tmp/image.png"),
            "image/png",
            AttachmentKind::Image,
            3,
        );
        app.paste("describe this");

        assert_eq!(app.editor.text(), "[Image #1] describe this");
    }

    #[test]
    fn attachment_insert_before_existing_separator_leaves_cursor_after_it() {
        let mut app = app();
        app.paste("left right");
        for _ in 0..6 {
            app.handle_key(press(KeyCode::Left));
        }
        app.attach(
            PathBuf::from("/tmp/image.png"),
            "image/png",
            AttachmentKind::Image,
            3,
        );
        app.paste("typed ");

        assert_eq!(app.editor.text(), "left [Image #1] typed right");
    }

    #[test]
    fn deleting_an_attachment_never_consumes_a_following_newline() {
        let mut app = app();
        app.attach(
            PathBuf::from("/tmp/image.png"),
            "image/png",
            AttachmentKind::Image,
            3,
        );
        app.editor.insert_char('\n');
        app.handle_key(press(KeyCode::Left));
        app.handle_key(press(KeyCode::Backspace));

        assert_eq!(app.editor.text(), "\n");
    }

    #[test]
    fn stale_cleared_attachment_metadata_does_not_consume_a_number() {
        let mut app = app();
        app.attach(
            PathBuf::from("/tmp/stale.png"),
            "image/png",
            AttachmentKind::Image,
            3,
        );
        app.editor.clear();
        app.attach(
            PathBuf::from("/tmp/current.png"),
            "image/png",
            AttachmentKind::Image,
            3,
        );

        assert_eq!(app.attachments[0].placeholder, "[Image #1]");
        assert_eq!(app.attachments.len(), 1);
    }

    #[test]
    fn attachment_numbering_resets_after_the_only_placeholder_is_deleted() {
        let mut app = app();
        app.attach(
            PathBuf::from("/tmp/first.png"),
            "image/png",
            AttachmentKind::Image,
            3,
        );
        app.handle_key(press(KeyCode::Backspace));
        app.attach(
            PathBuf::from("/tmp/second.png"),
            "image/png",
            AttachmentKind::Image,
            3,
        );

        assert_eq!(app.editor.text(), "[Image #1] ");
        assert_eq!(app.attachments[0].placeholder, "[Image #1]");
    }

    #[test]
    fn clipboard_image_preserves_spacing_and_leaves_cursor_at_placeholder_end() {
        for (text, cursor, expected, expected_cursor) in [
            ("", 0, "[Image #1]", 10),
            ("leftright", 4, "left [Image #1]right", 15),
            ("left", 4, "left [Image #1]", 15),
            ("left right", 4, "left [Image #1] right", 15),
            ("left  right", 5, "left [Image #1] right", 15),
            ("left\n\nright", 5, "left\n[Image #1]\nright", 15),
        ] {
            let mut app = app();
            app.editor.insert_str(text);
            app.editor.set_cursor(cursor);
            let path = tempfile::NamedTempFile::new().unwrap().into_temp_path();
            app.attach_attachment(Attachment::clipboard_image(
                crate::attachment::own_temp_path(path),
                0,
            ));

            assert_eq!(app.editor.text(), expected);
            assert_eq!(app.editor.cursor(), expected_cursor);
        }
    }

    fn accept_prompt_attachments(app: &mut App, attachments: &[super::Attachment]) {
        app.start_prompt(
            request_id("attachment"),
            super::SubmittedPrompt {
                text: app.editor.text().into(),
                attachments: attachments.to_vec(),
            },
            None,
        );
        settle_prompt(app, "attachment");
    }

    #[test]
    fn accepted_clipboard_image_file_lives_until_the_session_is_cleared() {
        let path = tempfile::NamedTempFile::new().unwrap().into_temp_path();
        let path_buf = path.to_path_buf();
        let mut app = app();
        app.attach_attachment(Attachment::clipboard_image(
            crate::attachment::own_temp_path(path),
            0,
        ));

        let accepted = app.attachments.clone();
        accept_prompt_attachments(&mut app, &accepted);
        assert!(path_buf.exists());
        drop(accepted);

        app.clear_attachments();
        assert!(!path_buf.exists());
    }

    #[test]
    fn accepting_only_submitted_attachments_reuses_the_highest_omitted_number() {
        let mut app = app();
        for name in ["accepted.png", "omitted.png"] {
            app.attach(
                PathBuf::from(format!("/tmp/{name}")),
                "image/png",
                AttachmentKind::Image,
                3,
            );
        }
        let accepted = vec![app.attachments[0].clone()];
        accept_prompt_attachments(&mut app, &accepted);
        app.editor.clear();
        app.attach(
            PathBuf::from("/tmp/reused.png"),
            "image/png",
            AttachmentKind::Image,
            3,
        );

        assert_eq!(app.attachments[0].placeholder, "[Image #2]");
    }

    #[test]
    fn attachment_numbering_continues_after_a_prompt_is_accepted() {
        let mut app = app();
        app.attach(
            PathBuf::from("/tmp/first.png"),
            "image/png",
            AttachmentKind::Image,
            3,
        );
        let accepted = app.attachments.clone();
        accept_prompt_attachments(&mut app, &accepted);
        app.editor.clear();
        app.attach(
            PathBuf::from("/tmp/second.png"),
            "image/png",
            AttachmentKind::Image,
            3,
        );

        assert_eq!(app.editor.text(), "[Image #2] ");
        assert_eq!(app.attachments[0].placeholder, "[Image #2]");
    }

    #[test]
    fn attachment_numbering_continues_from_replayed_session_history() {
        let mut app = app();
        app.apply_message(
            "history".into(),
            "look [Image #3](file:///tmp/third.png)".into(),
            vec![UserImage::new("AQID".into(), "image/png".into(), 0).unwrap()],
            false,
            MessageRole::User,
        );
        app.attach(
            PathBuf::from("/tmp/fourth.png"),
            "image/png",
            AttachmentKind::Image,
            3,
        );

        assert_eq!(app.editor.text(), "[Image #4] ");
    }

    #[test]
    fn audio_only_history_resumes_numbering_and_reset_starts_over() {
        let mut app = app();
        app.apply_message(
            "history".into(),
            "listen [Audio #7](file:///tmp/seven.wav)".into(),
            Vec::new(),
            false,
            MessageRole::User,
        );
        app.attach(
            PathBuf::from("/tmp/eight.wav"),
            "audio/wav",
            AttachmentKind::Audio,
            3,
        );
        assert_eq!(app.attachments[0].placeholder, "[Audio #8]");

        app.clear_attachments();
        app.editor.clear();
        app.attach(
            PathBuf::from("/tmp/one.wav"),
            "audio/wav",
            AttachmentKind::Audio,
            3,
        );
        assert_eq!(app.attachments[0].placeholder, "[Audio #1]");
    }

    #[test]
    fn literal_image_marker_does_not_change_numbering() {
        let mut app = app();
        app.apply_message(
            "history".into(),
            "literal [Image #999]".into(),
            Vec::new(),
            false,
            MessageRole::User,
        );
        app.attach(
            PathBuf::from("/tmp/image.png"),
            "image/png",
            AttachmentKind::Image,
            3,
        );

        assert_eq!(app.attachments[0].placeholder, "[Image #1]");
    }

    #[test]
    fn maximum_history_attachment_number_does_not_overflow_or_reuse_a_number() {
        let mut app = app();
        app.apply_message(
            "history".into(),
            format!("[Image #{}](file:///tmp/image.png)", usize::MAX),
            Vec::new(),
            false,
            MessageRole::User,
        );
        app.attach(
            PathBuf::from("/tmp/image.png"),
            "image/png",
            AttachmentKind::Image,
            3,
        );

        assert!(app.attachments.is_empty());
        assert!(app.editor.is_empty());
        assert_eq!(
            app.toast_text(),
            Some("attachment numbering exhausted — start a new session")
        );
    }

    #[test]
    fn attachment_aware_deletion_does_not_change_normal_text_behavior() {
        for key in [KeyCode::Backspace, KeyCode::Delete] {
            let mut app = app();
            app.paste("abc");
            if key == KeyCode::Delete {
                assert!(matches!(app.handle_key(press(KeyCode::Left)), Action::None));
            }

            assert!(matches!(app.handle_key(press(key)), Action::None));
            assert_eq!(app.editor.text(), "ab");
        }
    }

    #[test]
    fn deleting_highest_pending_attachment_reuses_its_number_after_an_accept() {
        let mut app = app();
        app.attach(
            PathBuf::from("/tmp/one.png"),
            "image/png",
            AttachmentKind::Image,
            3,
        );
        let accepted = app.attachments.clone();
        accept_prompt_attachments(&mut app, &accepted);
        app.editor.clear();
        for name in ["two.png", "three.png"] {
            app.attach(
                PathBuf::from(format!("/tmp/{name}")),
                "image/png",
                AttachmentKind::Image,
                3,
            );
        }
        app.handle_key(press(KeyCode::Backspace));
        app.attach(
            PathBuf::from("/tmp/reused.png"),
            "image/png",
            AttachmentKind::Image,
            3,
        );

        assert_eq!(app.attachments.last().unwrap().placeholder, "[Image #3]");
    }

    #[test]
    fn rejected_prompt_restores_draft_and_submitted_attachment_watermark() {
        let mut app = app();
        app.attach(
            PathBuf::from("/tmp/one.png"),
            "image/png",
            AttachmentKind::Image,
            3,
        );
        let accepted = app.attachments.clone();
        accept_prompt_attachments(&mut app, &accepted);
        app.editor.clear();
        app.attach(
            PathBuf::from("/tmp/two.png"),
            "image/png",
            AttachmentKind::Image,
            3,
        );
        let Action::Submit { prompt, .. } = app.handle_key(press(KeyCode::Enter)) else {
            panic!("expected submission");
        };

        app.paste(&prompt.text);
        app.restore_attachments(prompt.attachments);
        app.attach(
            PathBuf::from("/tmp/three.png"),
            "image/png",
            AttachmentKind::Image,
            3,
        );

        assert_eq!(app.editor.text(), "[Image #2] [Image #3] ");
        assert_eq!(
            app.attachments
                .iter()
                .map(|attachment| attachment.placeholder.as_str())
                .collect::<Vec<_>>(),
            ["[Image #2]", "[Image #3]"]
        );
    }

    #[test]
    fn available_command_updates_replace_the_session_set_and_clear_on_switch() {
        let mut app = app();
        app.start_session("one".into());
        app.apply(Update::AvailableCommands {
            session_id: "one".into(),
            commands: vec!["compact".into(), "review".into()],
        });
        app.apply(Update::AvailableCommands {
            session_id: "one".into(),
            commands: vec!["compact".into()],
        });
        assert_eq!(
            app.available_commands
                .iter()
                .map(|command| command.name.as_str())
                .collect::<Vec<_>>(),
            ["compact"]
        );

        app.apply(Update::AvailableCommands {
            session_id: "stale".into(),
            commands: vec!["ignored".into()],
        });
        assert_eq!(
            app.available_commands
                .iter()
                .map(|command| command.name.as_str())
                .collect::<Vec<_>>(),
            ["compact"]
        );

        app.apply(Update::AvailableCommands {
            session_id: "one".into(),
            commands: Vec::new(),
        });
        assert!(app.available_commands.is_empty());
        app.apply(Update::AvailableCommands {
            session_id: "one".into(),
            commands: vec!["compact".into()],
        });

        app.start_session("two".into());
        assert!(app.available_commands.is_empty());
    }

    #[test]
    fn switching_sessions_clears_pending_attachments() {
        let mut app = app();
        app.attach(
            PathBuf::from("/tmp/image.png"),
            "image/png",
            AttachmentKind::Image,
            3,
        );

        app.start_session("fresh".into());

        assert!(app.attachments.is_empty());
    }

    #[test]
    fn a_return_after_a_pause_still_sends() {
        let mut app = app();
        app.paste("first line");
        app.last_key = Some(Instant::now() - Duration::from_millis(500));
        let Action::Submit { prompt, .. } = app.handle_key(press(KeyCode::Enter)) else {
            panic!("expected the prompt to be sent");
        };
        assert_eq!(prompt.text, "first line");
    }

    #[test]
    fn login_is_exposed_only_for_advertised_terminal_auth_methods() {
        let mut unavailable = app();
        unavailable.paste("/login");
        unavailable.last_key = Some(Instant::now() - Duration::from_millis(500));
        let Action::Submit { prompt, .. } = unavailable.handle_key(press(KeyCode::Enter)) else {
            panic!("expected an ordinary prompt");
        };
        assert_eq!(prompt.text, "/login");

        let mut available = app();
        available.auth_methods = vec![
            AuthMethodTerminal::new("openai", "ChatGPT").args(vec![
                "auth".into(),
                "login".into(),
                "openai".into(),
            ]),
            AuthMethodTerminal::new("openrouter", "OpenRouter").args(vec![
                "auth".into(),
                "login".into(),
                "openrouter".into(),
            ]),
        ];
        available.paste("/login openrouter");
        available.last_key = Some(Instant::now() - Duration::from_millis(500));
        assert!(matches!(
            available.handle_key(press(KeyCode::Enter)),
            Action::Login(method) if method.method_id.0.as_ref() == "openrouter"
        ));
    }

    #[test]
    fn advertised_compact_command_is_submitted_unchanged() {
        let mut app = app();
        app.available_commands = vec!["compact".into()];
        app.paste("/compact continue with this");
        app.last_key = Some(Instant::now() - Duration::from_millis(500));
        let Action::Submit { prompt, .. } = app.handle_key(press(KeyCode::Enter)) else {
            panic!("expected an ordinary prompt");
        };
        assert_eq!(prompt.text, "/compact continue with this");
    }

    #[test]
    fn local_commands_win_advertised_name_collisions() {
        let mut app = app();
        app.available_commands = vec!["new".into()];
        app.paste("/new begin fresh");
        app.last_key = Some(Instant::now() - Duration::from_millis(500));
        assert!(matches!(
            app.handle_key(press(KeyCode::Enter)),
            Action::New { prompt: Some(prompt), presentation: SessionPresentation::Welcome } if prompt == "begin fresh"
        ));
    }

    #[test]
    fn tab_completes_a_slash_command_without_submitting() {
        let mut app = app();
        app.paste("/mo");
        assert_eq!(app.command_completions()[0].name, "/model");

        assert!(matches!(app.handle_key(press(KeyCode::Tab)), Action::None));
        assert_eq!(app.editor.text(), "/model");
        assert!(app.command_completions().is_empty());
    }

    #[test]
    fn usage_remains_local_while_idle_or_working() {
        for provider in [None, Some("openrouter"), Some("unknown provider")] {
            for phase in [
                Phase::Idle,
                Phase::Working,
                Phase::Blocked,
                Phase::Cancelling,
            ] {
                let mut app = app();
                let expected_phase = std::mem::discriminant(&phase);
                app.phase = phase;
                app.paste(&provider.map_or_else(
                    || "/usage".to_owned(),
                    |provider| format!("/usage {provider}"),
                ));
                app.last_key = None;
                assert!(
                    matches!(app.handle_key(press(KeyCode::Enter)), Action::Usage(value) if value.as_deref() == provider)
                );
                assert!(app.editor.is_empty());
                assert_eq!(std::mem::discriminant(&app.phase), expected_phase);
            }
        }
    }

    #[test]
    fn enter_activates_the_filtered_slash_command() {
        let mut app = app();
        app.paste("/ses");
        app.last_key = None;

        assert!(matches!(
            app.handle_key(press(KeyCode::Enter)),
            Action::ListSessions
        ));
        assert!(app.editor.is_empty());
    }

    #[test]
    fn enter_activates_the_arrow_selected_slash_command() {
        let mut app = app();
        app.paste("/");
        let index = app
            .command_completions()
            .iter()
            .position(|cmd| cmd.name == "/sessions")
            .unwrap();
        for _ in 0..index + 1 {
            app.handle_key(press(KeyCode::Down));
        }
        app.handle_key(press(KeyCode::Up));
        app.last_key = None;

        assert!(matches!(
            app.handle_key(press(KeyCode::Enter)),
            Action::ListSessions
        ));
    }

    #[test]
    fn enter_does_not_complete_a_dismissed_slash_command() {
        let mut app = app();
        app.paste("/ses");
        app.handle_key(press(KeyCode::Esc));
        app.last_key = None;

        let Action::Submit { prompt, .. } = app.handle_key(press(KeyCode::Enter)) else {
            panic!("expected the dismissed input to be submitted unchanged");
        };
        assert_eq!(prompt.text, "/ses");
    }

    #[test]
    fn catalog_update_preserves_dismissed_slash_command() {
        let mut app = app();
        app.start_session("one".into());
        app.paste("/ses");
        assert!(!app.command_completions().is_empty());
        app.handle_key(press(KeyCode::Esc));
        assert!(app.command_completions().is_empty());

        app.apply(Update::AvailableCommands {
            session_id: "one".into(),
            commands: vec!["session-review".into()],
        });
        assert!(app.command_completions().is_empty());
        app.last_key = None;

        let Action::Submit { prompt, .. } = app.handle_key(press(KeyCode::Enter)) else {
            panic!("expected the dismissed input to be submitted unchanged");
        };
        assert_eq!(prompt.text, "/ses");
    }

    #[test]
    fn enter_completion_preserves_active_turn_command_guard() {
        let mut app = app();
        app.phase = Phase::Working;
        app.can_steer = true;
        app.paste("/ses");
        app.last_key = None;

        assert!(matches!(
            app.handle_key(press(KeyCode::Enter)),
            Action::None
        ));
        assert_eq!(app.editor.text(), "/sessions");
        assert_eq!(
            app.toast_text(),
            Some("commands are available only while idle")
        );
    }

    #[test]
    fn modified_or_pasted_enter_does_not_accept_slash_completion() {
        for pasted in [false, true] {
            let mut app = app();
            app.paste("/ses");
            let key = if pasted {
                app.last_key = Some(Instant::now());
                press(KeyCode::Enter)
            } else {
                app.last_key = None;
                KeyEvent::new(KeyCode::Enter, KeyModifiers::SHIFT)
            };

            assert!(matches!(app.handle_key(key), Action::None));
            assert_eq!(app.editor.text(), "/ses\n");
        }
    }

    #[test]
    fn completion_keys_select_and_dismiss_before_normal_editor_actions() {
        let mut app = app();
        app.paste("/");
        let index = app
            .command_completions()
            .iter()
            .position(|command| command.name == "/resume")
            .unwrap();
        for _ in 0..index {
            app.handle_key(press(KeyCode::Down));
        }
        app.handle_key(press(KeyCode::Tab));
        assert_eq!(app.editor.text(), "/resume");

        app.editor.clear();
        app.paste("/m");
        app.handle_key(press(KeyCode::Esc));
        assert!(app.command_completions().is_empty());
        app.handle_key(press(KeyCode::Char('o')));
        assert_eq!(app.command_completions()[0].name, "/model");
    }

    #[test]
    fn tab_keeps_inserting_spaces_without_an_active_completion() {
        let mut app = app();
        app.paste("plain");
        app.handle_key(press(KeyCode::Tab));
        assert_eq!(app.editor.text(), "plain    ");
    }

    #[test]
    fn completion_is_hidden_after_arguments_but_available_while_working() {
        let mut app = app();
        app.paste("/model sonnet");
        assert!(app.command_completions().is_empty());

        app.editor.clear();
        app.paste("/mo");
        app.phase = Phase::Working;
        assert_eq!(app.command_completions()[0].name, "/model");
    }

    #[test]
    fn fresh_session_commands_select_their_presentation_and_optional_prompt() {
        for (input, expected_prompt, expected_presentation) in [
            ("/clear", None, SessionPresentation::Conversation),
            (
                "/clear next task",
                Some("next task"),
                SessionPresentation::Conversation,
            ),
            ("/new", None, SessionPresentation::Welcome),
            (
                "/new next task",
                Some("next task"),
                SessionPresentation::Welcome,
            ),
        ] {
            let mut app = app();
            app.paste(input);
            app.last_key = Some(Instant::now() - Duration::from_millis(500));
            let Action::New {
                prompt,
                presentation,
            } = app.handle_key(press(KeyCode::Enter))
            else {
                panic!("expected a fresh session for {input}");
            };
            assert_eq!(prompt.as_deref(), expected_prompt);
            assert_eq!(presentation, expected_presentation);
        }
    }

    #[test]
    fn new_command_carries_an_optional_first_prompt() {
        let mut app = app();
        app.paste("/new begin fresh");
        app.last_key = Some(Instant::now() - Duration::from_millis(500));
        let Action::New {
            prompt,
            presentation: SessionPresentation::Welcome,
        } = app.handle_key(press(KeyCode::Enter))
        else {
            panic!("expected a new session");
        };
        assert_eq!(prompt.as_deref(), Some("begin fresh"));
    }

    #[test]
    fn unknown_slash_commands_are_submitted_unchanged() {
        let mut app = app();
        app.paste("/newer keep this");
        app.last_key = Some(Instant::now() - Duration::from_millis(500));
        let Action::Submit { prompt, .. } = app.handle_key(press(KeyCode::Enter)) else {
            panic!("expected a model prompt");
        };
        assert_eq!(prompt.text, "/newer keep this");
    }

    fn request_id(id: &str) -> super::super::wire::RequestId {
        id.to_owned().into()
    }

    fn settle_prompt(app: &mut App, id: &str) {
        app.apply(Update::PromptSettled {
            id: request_id(id),
            result: Ok(id.to_owned().into()),
        });
    }

    #[test]
    fn active_submissions_use_advertised_delivery() {
        use super::super::wire::PromptDelivery;
        for (steer, queue, expected) in [
            (true, true, PromptDelivery::Steer),
            (false, true, PromptDelivery::Queue),
        ] {
            let mut app = app();
            app.can_steer = steer;
            app.can_queue = queue;
            app.apply(Update::State(StateUpdate::Running(
                RunningStateUpdate::new(),
            )));
            app.paste("change direction");
            let Action::Submit {
                prompt, delivery, ..
            } = app.handle_key(press(KeyCode::Enter))
            else {
                panic!("expected delivery-aware submission");
            };
            assert_eq!(delivery, Some(expected));
            assert_eq!(prompt.text, "change direction");
        }
    }

    #[test]
    fn response_and_user_update_reconcile_in_either_order() {
        for response_first in [true, false] {
            let mut app = queued_app();
            // A cancellation can be overtaken by insertion. Only the prompt
            // response settles the targeted request, even with identical text.
            app.pending_prompts[1].prompt.text = "pending a".into();
            app.prompt_cancel_sent(&request_id("a"));
            if response_first {
                app.apply(Update::PromptSettled {
                    id: request_id("a"),
                    result: Ok("agent-owned-id".into()),
                });
                assert_eq!(app.pending_prompts.len(), 2);
                assert!(
                    !app.blocks
                        .iter()
                        .any(|block| matches!(block, Block::User(_)))
                );
            }
            app.apply(Update::UserMessage {
                id: "agent-owned-id".into(),
                text: "pending a".into(),
                images: vec![],
                append: false,
            });
            if !response_first {
                assert_eq!(app.pending_prompts.len(), 3);
                app.apply(Update::PromptSettled {
                    id: request_id("a"),
                    result: Ok("agent-owned-id".into()),
                });
            }
            assert_eq!(app.pending_prompts.len(), 2);
            assert_eq!(
                app.blocks
                    .iter()
                    .filter(|block| matches!(block, Block::User(_)))
                    .count(),
                1
            );
        }
    }

    fn queued_app() -> App {
        let mut app = app();
        app.can_steer = true;
        app.apply(Update::State(StateUpdate::Running(
            RunningStateUpdate::new(),
        )));
        for id in ["a", "b", "c"] {
            app.start_prompt(
                request_id(id),
                SubmittedPrompt {
                    text: format!("pending {id}"),
                    attachments: vec![],
                },
                Some(super::super::wire::PromptDelivery::Steer),
            );
        }
        app
    }

    #[test]
    fn queued_focus_preserves_global_task_view_and_copy_shortcuts() {
        for drained in [false, true] {
            let mut app = queued_app();
            app.paste("draft");
            app.latest_agent_source = "answer".into();
            app.handle_key(press(KeyCode::F(2)));
            if drained {
                for id in ["a", "b", "c"] {
                    settle_prompt(&mut app, id);
                }
            }
            // Without background work Ctrl+K is an editor key, so suppress it.
            app.handle_key(modified_press(KeyCode::Char('k'), KeyModifiers::CONTROL));
            assert_eq!(app.editor.text(), "draft");
            app.handle_key(modified_press(KeyCode::Char('l'), KeyModifiers::CONTROL));
            assert!(app.show_logs);
            assert!(matches!(
                app.handle_key(modified_press(KeyCode::Char('y'), KeyModifiers::CONTROL)),
                Action::Copy(text) if text == "answer"
            ));
            app.apply(Update::ToolStarted {
                id: "foreground".into(),
                title: "compose".into(),
                kind: ToolKind::Other,
                script: None,
                backgrounded: false,
            });
            assert!(matches!(
                app.handle_key(modified_press(KeyCode::Char('b'), KeyModifiers::SUPER)),
                Action::DetachCompose(id) if id == "foreground"
            ));
            app.apply(Update::ToolStarted {
                id: "background".into(),
                title: "compose".into(),
                kind: ToolKind::Other,
                script: None,
                backgrounded: true,
            });
            assert!(matches!(
                app.handle_key(modified_press(KeyCode::Char('k'), KeyModifiers::CONTROL)),
                Action::CancelBackground(id) if id == "background"
            ));
            assert_eq!(app.queue_focused, !drained);
            assert_eq!(app.editor.text(), "draft");
        }
    }

    #[test]
    fn empty_queue_does_not_capture_composer_focus() {
        let mut app = app();
        app.paste("draft");
        app.handle_key(press(KeyCode::F(2)));
        assert!(!app.queue_focused);
        assert!(!app.queue_handoff);
        assert!(app.selected_prompt.is_none());
        assert_eq!(app.toast_text(), Some("no pending messages"));
        app.handle_key(press(KeyCode::Char('!')));
        assert_eq!(app.editor.text(), "draft!");
    }

    #[test]
    fn pending_requests_survive_idle_and_queue_handoff_guards_the_draft() {
        let mut app = queued_app();
        app.paste("draft");
        app.handle_key(press(KeyCode::F(2)));
        app.apply(Update::State(StateUpdate::Idle(
            IdleStateUpdate::new().stop_reason(StopReason::EndTurn),
        )));
        assert_eq!(app.pending_prompts.len(), 3);
        assert!(app.queue_focused);
        for id in ["a", "b", "c"] {
            settle_prompt(&mut app, id);
        }
        assert!(!app.queue_focused);
        assert!(app.queue_handoff);
        for key in [KeyCode::Enter, KeyCode::Backspace, KeyCode::Delete] {
            assert!(matches!(app.handle_key(press(key)), Action::None));
            assert_eq!(app.editor.text(), "draft");
        }
        app.handle_key(press(KeyCode::Esc));
        assert!(!app.queue_handoff);
        assert_eq!(app.editor.text(), "draft");
    }

    #[test]
    fn typing_paste_and_cursor_movement_acknowledge_queue_handoff() {
        for interaction in ["typing", "paste", "cursor"] {
            let mut app = queued_app();
            app.paste("draft");
            app.handle_key(press(KeyCode::F(2)));
            for id in ["a", "b", "c"] {
                settle_prompt(&mut app, id);
            }
            assert!(app.queue_handoff);
            match interaction {
                "typing" => {
                    app.handle_key(press(KeyCode::Char('!')));
                }
                "paste" => app.paste("!"),
                "cursor" => {
                    app.handle_key(press(KeyCode::Left));
                }
                _ => unreachable!(),
            }
            assert!(!app.queue_handoff, "{interaction}");
            assert!(!app.queue_focused);
            app.apply(Update::State(StateUpdate::Idle(
                IdleStateUpdate::new().stop_reason(StopReason::EndTurn),
            )));
            assert!(
                !app.queue_handoff,
                "turn completion must not rearm the handoff"
            );
            app.last_key = None;
            assert!(matches!(
                app.handle_key(press(KeyCode::Enter)),
                Action::Submit { .. }
            ));
        }
    }

    #[test]
    fn explicit_queue_exit_and_session_switch_do_not_require_handoff_acknowledgement() {
        let mut app = queued_app();
        app.paste("draft");
        app.handle_key(press(KeyCode::F(2)));
        app.handle_key(press(KeyCode::Esc));
        assert!(!app.queue_handoff);
        app.handle_key(press(KeyCode::F(2)));
        for id in ["a", "b", "c"] {
            settle_prompt(&mut app, id);
        }
        assert!(app.queue_handoff);
        app.start_session("other-session".into());
        assert!(!app.queue_handoff);
        assert_eq!(app.editor.text(), "draft");
    }

    #[test]
    fn backspace_and_delete_cancel_only_the_selected_request() {
        use super::super::wire;
        for key in [KeyCode::Backspace, KeyCode::Delete] {
            let mut app = queued_app();
            app.paste("draft");
            app.handle_key(press(KeyCode::F(2)));
            app.handle_key(press(KeyCode::Down));
            let Action::CancelPrompt { id } = app.handle_key(press(key)) else {
                panic!("expected request cancellation");
            };
            assert_eq!(id, request_id("b"));
            app.prompt_cancel_sent(&id);
            assert_eq!(app.pending_prompts.len(), 3);
            assert!(matches!(app.handle_key(press(key)), Action::None));
            app.apply(Update::PromptSettled {
                id,
                result: Err(wire::Error::request_cancelled().into()),
            });
            assert_eq!(app.pending_prompts.len(), 2);
            assert_eq!(app.selected_prompt, Some(request_id("c")));
            assert_eq!(app.editor.text(), "draft");
        }
    }

    #[test]
    fn queued_ctrl_c_cancels_then_quits_even_after_delivery_empties_selection() {
        for empty in [false, true] {
            let mut app = queued_app();
            app.paste("draft");
            app.handle_key(press(KeyCode::F(2)));
            if empty {
                for id in ["a", "b", "c"] {
                    settle_prompt(&mut app, id);
                }
            }
            assert!(matches!(
                app.handle_key(modified_press(KeyCode::Char('c'), KeyModifiers::CONTROL)),
                Action::Cancel
            ));
            assert_eq!(app.editor.text(), "draft");
            assert!(matches!(
                app.handle_key(modified_press(KeyCode::Char('c'), KeyModifiers::CONTROL)),
                Action::Quit
            ));
        }
    }

    #[test]
    fn queued_ctrl_c_retains_idle_clear_then_quit_semantics() {
        let mut app = app();
        app.paste("draft");
        app.handle_key(press(KeyCode::F(2)));
        assert!(matches!(
            app.handle_key(modified_press(KeyCode::Char('c'), KeyModifiers::CONTROL)),
            Action::None
        ));
        assert!(app.editor.is_empty());
        assert!(matches!(
            app.handle_key(modified_press(KeyCode::Char('c'), KeyModifiers::CONTROL)),
            Action::Quit
        ));
    }

    #[test]
    fn queued_ctrl_d_keeps_empty_composer_exit_semantics() {
        let mut app = queued_app();
        app.handle_key(press(KeyCode::F(2)));
        assert!(matches!(
            app.handle_key(modified_press(KeyCode::Char('d'), KeyModifiers::CONTROL)),
            Action::Quit
        ));
        app.paste("draft");
        assert!(matches!(
            app.handle_key(modified_press(KeyCode::Char('d'), KeyModifiers::CONTROL)),
            Action::None
        ));
        assert_eq!(app.editor.text(), "draft");
    }

    #[test]
    fn rejected_prompt_with_media_is_recallable_without_overwriting_the_composer() {
        let mut app = app();
        app.attach("old.png".into(), "image/png", AttachmentKind::Image, 5);
        let Action::Submit {
            prompt, delivery, ..
        } = app.handle_key(press(KeyCode::Enter))
        else {
            panic!("expected submission");
        };
        let media = prompt.attachments.clone();
        let text = prompt.text.clone();
        let id = request_id("media");
        app.start_prompt(id.clone(), prompt, delivery);
        app.paste("new draft");
        app.attach("new.png".into(), "image/png", AttachmentKind::Image, 5);
        assert_ne!(app.attachments[0].placeholder, media[0].placeholder);
        let newer_draft = app.editor.text().to_owned();
        let newer_media = app.attachments.clone();
        app.apply(Update::PromptSettled {
            id,
            result: Err(agent_client_protocol::Error::invalid_params()),
        });
        app.handle_key(press(KeyCode::F(2)));
        app.handle_key(press(KeyCode::Enter));
        assert_eq!(app.editor.text(), newer_draft);
        assert_eq!(app.attachments, newer_media);
        app.editor.clear();
        app.handle_key(press(KeyCode::Enter));
        assert_eq!(app.editor.text(), text);
        assert_eq!(app.attachments, media);
        assert!(app.pending_prompts.is_empty());
    }

    #[test]
    fn active_text_is_preserved_when_no_delivery_modes_are_advertised() {
        let mut app = app();
        app.apply(Update::State(StateUpdate::Running(
            RunningStateUpdate::new(),
        )));
        app.paste("wait");
        app.last_key = Some(Instant::now() - Duration::from_millis(500));
        assert!(matches!(
            app.handle_key(press(KeyCode::Enter)),
            Action::None
        ));
        assert_eq!(app.editor.text(), "wait");
    }

    #[test]
    fn new_command_waits_for_the_active_turn_to_be_idle() {
        let mut app = app();
        app.push_user("working".into());
        app.paste("/new");
        app.last_key = Some(Instant::now() - Duration::from_millis(500));
        assert!(matches!(
            app.handle_key(press(KeyCode::Enter)),
            Action::None
        ));
        assert_eq!(app.editor.text(), "/new");
    }

    #[test]
    fn storage_status_survives_session_switch_and_clears_after_recovery() {
        let mut app = app();
        app.start_session("old".into());
        // Storage events must bypass the session routing guard.
        app.apply(Update::Runtime(RuntimeEvent::StorageStatus {
            pending: true,
            exhausted: false,
        }));
        assert!(app.storage_pending);
        assert!(!app.show_logs);
        app.start_session("new".into());
        assert!(app.storage_pending);
        app.apply(Update::Runtime(RuntimeEvent::StorageStatus {
            pending: false,
            exhausted: false,
        }));
        assert!(!app.storage_pending);
        app.apply(Update::Runtime(RuntimeEvent::StorageStatus {
            pending: false,
            exhausted: true,
        }));
        assert!(app.storage_exhausted);
    }

    #[test]
    fn switching_sessions_restores_the_initial_view_but_retains_diagnostics() {
        let mut app = app();
        app.blocks
            .push(Block::User("old transcript".to_string().into()));
        app.logs.push("diagnostic".into());
        app.show_logs = true;
        app.usage = Some(super::ContextUsage { used: 1, size: 2 });
        app.start_session("fresh".into());
        assert_eq!(app.session_id.as_deref(), Some("fresh"));
        assert!(app.blocks.is_empty());
        assert!(app.usage.is_none());
        assert!(!app.show_logs);
        assert_eq!(app.logs, ["diagnostic"]);
    }

    #[test]
    fn option_arrow_legacy_sequences_move_by_word() {
        let mut app = app();
        app.paste("first second");

        app.handle_key(modified_press(KeyCode::Char('b'), KeyModifiers::ALT));
        assert_eq!(app.editor.wrapped(80).1, (0, 6));
        assert_eq!(app.editor.text(), "first second");

        app.handle_key(modified_press(KeyCode::Char('f'), KeyModifiers::ALT));
        assert_eq!(app.editor.wrapped(80).1, (0, 12));
        assert_eq!(app.editor.text(), "first second");
    }

    #[test]
    fn maps_clicked_link_columns_in_the_visible_viewport() {
        let mut app = app();
        app.transcript_left = 4;
        app.scroll = 20;
        app.row_links = vec![
            vec![LinkHit {
                start: 2,
                end: 8,
                url: "https://example.com".into(),
            }]
            .into(),
        ];

        assert_eq!(
            app.clicked_link(7, 0).as_deref(),
            Some("https://example.com")
        );
        assert!(app.clicked_link(12, 0).is_none());
    }

    #[test]
    fn ignores_clicks_while_follow_scroll_is_waiting_for_a_redraw() {
        let mut app = app();
        app.scroll = usize::MAX;
        app.viewport = 2;
        app.transcript_width = 10;
        app.row_calls = vec![None, None];
        app.row_links = vec![RowLinks::default(), RowLinks::default()];

        app.click(0, 1);

        assert!(app.clicked_link(0, 1).is_none());
    }

    #[test]
    fn detects_graphical_sessions() {
        use std::ffi::OsStr;

        assert!(!super::has_graphical_session(None, None));
        assert!(!super::has_graphical_session(Some(OsStr::new("")), None));
        assert!(super::has_graphical_session(Some(OsStr::new(":0")), None));
        assert!(super::has_graphical_session(
            None,
            Some(OsStr::new("wayland-0"))
        ));
    }

    #[test]
    fn copies_latest_agent_source_across_tool_boundaries() {
        let mut app = app();
        app.push_user("first".into());
        app.apply(Update::test_text("# Heading\n\tindented  ".into()));
        compose(&mut app, "value = tool({})");
        app.apply(Update::AgentMessage {
            id: "post-tool-agent".into(),
            text: "\n\n- item".into(),
            append: true,
        });

        let action = app.handle_key(modified_press(KeyCode::Char('y'), KeyModifiers::CONTROL));
        let Action::Copy(text) = action else {
            panic!("expected clipboard action");
        };
        assert_eq!(text, "# Heading\n\tindented  \n\n- item");
    }

    #[test]
    fn copies_only_agent_text_after_the_latest_user_message() {
        let mut app = app();
        app.apply(Update::test_text("old".into()));
        app.apply(Update::State(StateUpdate::Idle(
            IdleStateUpdate::new().stop_reason(StopReason::EndTurn),
        )));
        app.push_user("next".into());
        app.apply(Update::AgentMessage {
            id: "next-agent".into(),
            text: "new".into(),
            append: true,
        });

        assert_eq!(app.latest_agent_text().as_deref(), Some("new"));
    }

    #[test]
    fn assistant_images_preserve_bytes_and_split_streamed_text() {
        let mut app = app();
        app.apply(Update::test_text("before".into()));
        let image = UserImage::new("AQID".into(), "image/png".into(), 0).unwrap();
        let key = image.key;
        app.apply(Update::AgentImage {
            id: "test-agent".into(),
            image,
            append: true,
        });
        app.apply(Update::test_text("after".into()));
        app.apply(Update::test_text(" more".into()));
        let [Block::AgentParts(parts)] = app.blocks.as_slice() else {
            panic!("expected one multipart message");
        };
        let [
            AgentPart::Text(before),
            AgentPart::Image(image),
            AgentPart::Text(after),
        ] = parts.as_slice()
        else {
            panic!("expected ordered text, image, text");
        };
        assert_eq!(before, "before");
        assert_eq!(after, "after more");
        assert_eq!(image.data, "AQID");
        assert_eq!(image.mime_type, "image/png");
        assert_eq!(image.key, key);
        assert_eq!(app.retained_image_source_bytes, 4);
        assert_eq!(app.latest_agent_text().as_deref(), Some("beforeafter more"));
    }

    #[test]
    fn user_appends_preserve_image_lines_and_label_byte_ranges() {
        let mut app = app();
        for (text, image_line) in [
            ("α\nbeta", None),
            (" plus", None),
            ("[Image #1]", Some(0)),
            ("after", None),
            ("\n[Image #2]", Some(1)),
        ] {
            app.apply(Update::UserMessage {
                id: "user-stream".into(),
                text: text.into(),
                append: true,
                images: image_line
                    .map(|line| UserImage::new("AQID".into(), "image/png".into(), line).unwrap())
                    .into_iter()
                    .collect(),
            });
        }
        let Block::User(message) = &app.blocks[0] else {
            panic!("user");
        };
        assert_eq!(message.text, "α\nbeta plus\n[Image #1]\nafter\n[Image #2]");
        assert_eq!(
            message
                .images
                .iter()
                .map(|image| image.line)
                .collect::<Vec<_>>(),
            [2, 4]
        );
        for (image, label) in message.images.iter().zip(["[Image #1]", "[Image #2]"]) {
            assert_eq!(&message.text[image.open_label.clone().unwrap()], label);
        }
    }

    #[test]
    fn multipart_append_then_replacement_preserves_source_and_releases_images() {
        let mut app = app();
        let image = UserImage::new("AQID".into(), "image/png".into(), 0).unwrap();
        app.apply(Update::AgentParts {
            id: "parts".into(),
            parts: vec![
                AgentPart::Text("before".into()),
                AgentPart::Image(image),
                AgentPart::Text("after".into()),
            ],
        });
        app.apply(Update::AgentMessage {
            id: "parts".into(),
            text: " appended".into(),
            append: true,
        });
        assert_eq!(
            app.latest_agent_text().as_deref(),
            Some("beforeafter appended")
        );
        assert_eq!(app.retained_image_source_bytes, 4);
        let Block::AgentParts(parts) = &app.blocks[0] else {
            panic!("parts");
        };
        assert!(matches!(parts.last(), Some(AgentPart::Text(text)) if text == "after appended"));
        app.apply(Update::AgentParts {
            id: "parts".into(),
            parts: vec![AgentPart::Text("replacement".into())],
        });
        assert_eq!(app.latest_agent_text().as_deref(), Some("replacement"));
        assert_eq!(app.retained_image_source_bytes, 0);
        app.apply(Update::AgentMessage {
            id: "parts".into(),
            text: " tail".into(),
            append: true,
        });
        assert_eq!(app.latest_agent_text().as_deref(), Some("replacement tail"));
    }

    #[test]
    fn assistant_images_complete_upsert_replaces_stream_and_shrinks_in_place() {
        let mut app = app();
        let image = UserImage::new("AQID".into(), "image/png".into(), 0).unwrap();
        app.apply(Update::test_text("before".into()));
        app.apply(Update::AgentImage {
            id: "test-agent".into(),
            image: image.clone(),
            append: true,
        });
        app.apply(Update::test_text("after".into()));
        app.push_block(Block::Notice("following block".into()));
        for _ in 0..2 {
            app.apply(Update::AgentParts {
                id: "test-agent".into(),
                parts: vec![
                    AgentPart::Text("complete".into()),
                    AgentPart::Image(image.clone()),
                    AgentPart::Image(image.clone()),
                    AgentPart::Text("end".into()),
                ],
            });
            assert_eq!(app.blocks.len(), 2);
            assert_eq!(app.retained_image_source_bytes, 8);
            assert!(matches!(&app.blocks[0], Block::AgentParts(parts) if parts.len() == 4));
            assert_eq!(app.latest_agent_text().as_deref(), Some("completeend"));
        }
        app.apply(Update::AgentParts {
            id: "test-agent".into(),
            parts: vec![AgentPart::Image(image)],
        });
        assert_eq!(app.blocks.len(), 2);
        assert_eq!(app.retained_image_source_bytes, 4);
        assert!(matches!(&app.blocks[0], Block::AgentParts(parts) if parts.len() == 1));
        app.apply(Update::AgentMessage {
            id: "test-agent".into(),
            text: "only text".into(),
            append: false,
        });
        assert_eq!(app.retained_image_source_bytes, 0);
        assert!(matches!(&app.blocks[0], Block::Agent(text) if text == "only text"));
        assert!(matches!(&app.blocks[1], Block::Notice(text) if text == "following block"));
        app.apply(Update::AgentParts {
            id: "test-agent".into(),
            parts: Vec::new(),
        });
        assert_eq!(app.blocks.len(), 2);
        assert!(matches!(&app.blocks[0], Block::Agent(text) if text.is_empty()));
    }

    #[test]
    fn assistant_images_share_source_budget_and_release_replaced_bytes() {
        let mut app = app();
        let image = UserImage::new("AQID".into(), "image/png".into(), 0).unwrap();
        for _ in 0..2 {
            app.apply(Update::AgentImage {
                id: "image".into(),
                image: image.clone(),
                append: false,
            });
            assert_eq!(app.retained_image_source_bytes, 4);
            assert_eq!(app.blocks.len(), 1);
        }
        app.apply(Update::AgentMessage {
            id: "image".into(),
            text: "replacement".into(),
            append: false,
        });
        assert_eq!(app.retained_image_source_bytes, 0);
        let large = UserImage::new("A".repeat(12 * 1024 * 1024), "image/png".into(), 0).unwrap();
        for index in 0..3 {
            app.apply(Update::AgentImage {
                id: format!("large-{index}"),
                image: large.clone(),
                append: true,
            });
        }
        assert_eq!(app.retained_image_source_bytes, 24 * 1024 * 1024);
        assert!(matches!(app.blocks.last(), Some(Block::Agent(text)) if text == "[Image]"));
    }

    #[test]
    fn streams_agent_text_into_one_block() {
        let mut app = app();
        app.apply(Update::test_text("he".into()));
        app.apply(Update::test_text("llo".into()));
        assert_eq!(app.blocks.len(), 1);
        let Some(Block::Agent(text)) = app.blocks.last() else {
            panic!("expected an agent block");
        };
        assert_eq!(text, "hello");
    }

    #[test]
    fn autonomous_text_starts_a_new_block_after_turn_end() {
        let mut app = app();
        app.apply(Update::test_text("Started.".into()));
        app.apply(Update::State(StateUpdate::Idle(
            IdleStateUpdate::new().stop_reason(StopReason::EndTurn),
        )));
        app.apply(Update::AgentMessage {
            id: "autonomous".into(),
            text: "RAVENS_".into(),
            append: true,
        });
        app.apply(Update::AgentMessage {
            id: "autonomous".into(),
            text: "HARBOR_INEVITABLE".into(),
            append: true,
        });

        let agents = app
            .blocks
            .iter()
            .filter_map(|block| match block {
                Block::Agent(text) => Some(text.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(agents, ["Started.", "RAVENS_HARBOR_INEVITABLE"]);
        assert_eq!(
            app.latest_agent_text().as_deref(),
            Some("RAVENS_HARBOR_INEVITABLE")
        );
    }

    #[test]
    fn session_title_tracks_acp_patches_before_and_after_catalog_load() {
        use crate::{SessionUpdate, UpdateSessionNotification, translate_for_session, wire};

        let mut app = app();
        app.start_session("saved".into());
        app.apply(Update::UserMessage {
            id: "first".into(),
            text: "First prompt".into(),
            images: Vec::new(),
            append: false,
        });
        let patches = |info| {
            translate_for_session(
                UpdateSessionNotification::new("saved", SessionUpdate::SessionInfoUpdate(info)),
                "saved",
            )
        };
        let info = wire::SessionInfoUpdate::new();
        assert!(patches(info.clone()).is_empty());
        assert!(patches(info.clone().title("bad\nname")).is_empty());
        for update in patches(info.clone().title("Generated")) {
            app.apply(update);
        }
        assert_eq!(app.session_title().as_deref(), Some("Generated"));
        app.apply(Update::SessionCatalog(Ok(vec![
            kit_core::session::CatalogEntry {
                id: "saved".into(),
                title: Some("Stale".into()),
                additional_directories: Vec::new(),
                preview: None,
                is_subagent: false,
                updated_at: 0,
                session_incarnation: None,
                forked_from: None,
                forked_from_incarnation: None,
            },
        ])));
        assert_eq!(app.session_choices[0].title.as_deref(), Some("Generated"));
        for update in patches(info.clone().title(None::<String>)) {
            app.apply(update);
        }
        assert_eq!(app.session_title().as_deref(), Some("First prompt"));
        assert_eq!(app.session_choices[0].title, None);
        let delayed = patches(info.title("Late"));
        app.start_session("another".into());
        for update in delayed {
            app.apply(update);
        }
        assert_eq!(app.session_title(), None);
        assert_eq!(app.session_choices[0].title, None);
    }

    #[test]
    fn each_background_completion_seals_the_previous_agent_stream() {
        let mut app = app();
        app.apply(Update::ToolStarted {
            id: "background".into(),
            title: "compose".into(),
            kind: ToolKind::Other,
            script: None,
            backgrounded: true,
        });
        app.apply(Update::test_text("first completion".into()));
        app.apply(Update::ToolPatched {
            id: "background".into(),
            title: None,
            kind: None,
            status: Some(ToolCallStatus::Completed),
            script: None,
            output: None,
            images: None,
            append_output: false,
            intent: None,
            backgrounded: false,
        });
        app.apply(Update::AgentMessage {
            id: "second".into(),
            text: "second completion".into(),
            append: true,
        });
        app.apply(Update::AgentMessage {
            id: "second".into(),
            text: " continued".into(),
            append: true,
        });

        let agents = app
            .blocks
            .iter()
            .filter_map(|block| match block {
                Block::Agent(text) => Some(text.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(agents, ["first completion", "second completion continued"]);
        assert_eq!(
            app.latest_agent_text().as_deref(),
            Some("second completion continued")
        );
    }

    fn model_choice(provider: &str, model: &str) -> super::ModelChoice {
        super::ModelChoice {
            id: format!("{provider}:{model}"),
            provider: provider.into(),
            model: model.into(),
        }
    }

    fn similar_models() -> Vec<super::ModelChoice> {
        vec![
            model_choice("openai-subscription", "gpt-4o"),
            model_choice("openai-subscription", "gpt-4o-mini"),
            model_choice("openai-subscription", "gpt-5.4"),
            model_choice("anthropic", "claude-3-5-haiku"),
            model_choice("anthropic", "claude-3-7-sonnet"),
            model_choice("openrouter", "anthropic/claude-sonnet-4"),
        ]
    }

    fn provider_names(app: &App) -> Vec<&str> {
        app.selected_model_providers()
            .into_iter()
            .map(|row| row.name)
            .collect()
    }

    fn sign_in(method_id: &str, provider: &str) -> AuthMethodTerminal {
        AuthMethodTerminal::new(method_id, format!("Sign in to {provider}")).meta(
            serde_json::Map::from_iter([(
                kit_core::protocols::acp::AUTH_PROVIDER_META.into(),
                serde_json::Value::from(provider),
            )]),
        )
    }

    fn signed_in_app(providers: &[&str]) -> App {
        let mut app = app();
        app.set_model_choices(vec![model_choice("openai-subscription", "gpt-5.4")]);
        app.set_catalog_providers(Some(providers.iter().map(|&name| name.into()).collect()));
        app.auth_methods = vec![
            sign_in("openai", "openai-subscription"),
            sign_in("openrouter", "openrouter"),
            sign_in("anthropic", "anthropic"),
        ];
        app
    }

    #[test]
    fn model_dialog_lists_signed_out_providers_after_active_ones_and_logs_in() {
        let mut app = signed_in_app(&["openai-subscription"]);
        app.open_model_dialog();

        let rows = app.selected_model_providers();
        assert_eq!(
            rows.iter().map(|row| row.name).collect::<Vec<_>>(),
            ["openai-subscription", "openrouter", "anthropic"]
        );
        assert_eq!(
            rows.iter()
                .map(|row| row.login.is_some())
                .collect::<Vec<_>>(),
            [false, true, true]
        );

        app.handle_key(press(KeyCode::Tab));
        for character in "anthr".chars() {
            app.handle_key(press(KeyCode::Char(character)));
        }
        assert_eq!(provider_names(&app), ["anthropic"]);
        let Action::Login(method) = app.handle_key(press(KeyCode::Enter)) else {
            panic!("expected login");
        };
        assert_eq!(method.method_id.0.as_ref(), "anthropic");
        assert!(app.model_dialog.is_none());

        // The refreshed catalog lists the provider, so its models reopen with
        // the defaults choice the user made before signing in.
        app.set_model_choices(vec![
            model_choice("openai-subscription", "gpt-5.4"),
            model_choice("anthropic", "claude-sonnet-4-5"),
        ]);
        app.set_catalog_providers(Some(vec!["openai-subscription".into(), "anthropic".into()]));
        app.finish_provider_login();
        let dialog = app.model_dialog.as_ref().expect("model dialog");
        assert_eq!(dialog.provider.as_deref(), Some("anthropic"));
        assert!(dialog.save_defaults);
        assert_eq!(
            app.selected_model_choices()
                .iter()
                .map(|choice| choice.model.as_str())
                .collect::<Vec<_>>(),
            ["claude-sonnet-4-5"]
        );
    }

    #[test]
    fn failed_provider_sign_in_does_not_reopen_the_dialog() {
        let mut app = signed_in_app(&["openai-subscription"]);
        app.open_model_dialog();
        for character in "anthr".chars() {
            app.handle_key(press(KeyCode::Char(character)));
        }
        assert!(matches!(
            app.handle_key(press(KeyCode::Enter)),
            Action::Login(_)
        ));
        app.finish_provider_login();
        assert!(app.model_dialog.is_none());
    }

    #[test]
    fn signed_in_providers_without_models_are_not_offered_sign_in() {
        // Anthropic has credentials but its model discovery came back empty.
        let mut app = signed_in_app(&["openai-subscription", "anthropic"]);
        app.open_model_dialog();
        let rows = app.selected_model_providers();
        assert_eq!(
            rows.iter()
                .map(|row| (row.name, row.login.is_some()))
                .collect::<Vec<_>>(),
            [
                ("openai-subscription", false),
                ("anthropic", false),
                ("openrouter", true)
            ]
        );
    }

    #[test]
    fn provider_sign_in_waits_for_the_current_turn() {
        let mut app = signed_in_app(&["openai-subscription"]);
        app.open_model_dialog();
        app.phase = Phase::Working;
        app.model_dialog.as_mut().unwrap().selected = 2;
        assert!(matches!(
            app.handle_key(press(KeyCode::Enter)),
            Action::None
        ));
        assert!(app.model_dialog.is_some());
        assert!(app.provider_login.is_none());
    }

    #[test]
    fn model_command_offers_sign_in_only_once_the_catalog_is_known() {
        let mut app = app();
        app.auth_methods = vec![
            sign_in("anthropic", "anthropic"),
            AuthMethodTerminal::new("unknown", "Sign in elsewhere"),
        ];
        app.editor.insert_str("/model");
        app.handle_key(press(KeyCode::Enter));
        assert!(app.model_dialog.is_none());

        app.set_catalog_providers(Some(Vec::new()));
        app.editor.clear();
        app.last_key = None;
        app.editor.insert_str("/model");
        app.handle_key(press(KeyCode::Enter));
        assert_eq!(provider_names(&app), ["anthropic"]);
    }

    #[test]
    fn sessions_command_defers_catalog_work_to_the_event_loop() {
        let mut app = app();
        app.editor.insert_str("/sessions");
        assert!(matches!(
            app.handle_key(press(KeyCode::Enter)),
            Action::ListSessions
        ));
        assert!(app.session_dialog.is_none());
        app.editor.insert_str("/sessions");
        assert!(matches!(
            app.handle_key(press(KeyCode::Enter)),
            Action::None
        ));
        assert!(app.session_catalog_pending);

        app.start_session("replacement".into());
        assert!(!app.session_catalog_pending);
    }

    #[test]
    fn session_catalog_update_opens_the_dialog() {
        let mut app = app();
        assert!(matches!(
            app.handle_key(press(KeyCode::Char('@'))),
            Action::SearchFiles { .. }
        ));
        app.apply(Update::SessionCatalog(Ok(vec![
            kit_core::session::CatalogEntry {
                additional_directories: Vec::new(),
                id: "saved".into(),
                title: Some("Saved".into()),
                preview: None,
                is_subagent: false,
                updated_at: 0,
                session_incarnation: None,
                forked_from: None,
                forked_from_incarnation: None,
            },
        ])));
        assert_eq!(app.session_choices[0].id, "saved");
        assert!(app.session_dialog.is_some());
        assert!(app.file_picker.is_none());
    }

    #[test]
    fn session_dialog_selects_a_catalog_entry_for_existing_resume_flow() {
        let mut app = app();
        app.session_choices = ["newer", "older"]
            .into_iter()
            .map(|id| kit_core::session::CatalogEntry {
                additional_directories: Vec::new(),
                id: id.into(),
                title: Some(format!("{id} title")),
                preview: None,
                is_subagent: false,
                updated_at: 0,
                session_incarnation: None,
                forked_from: None,
                forked_from_incarnation: None,
            })
            .collect();
        app.session_dialog = Some(super::SessionDialog {
            selected: 0,
            rename: None,
        });

        assert!(matches!(app.handle_key(press(KeyCode::Down)), Action::None));
        assert!(matches!(
            app.handle_key(press(KeyCode::Enter)),
            Action::Resume(id) if id == "older"
        ));
        assert!(app.session_dialog.is_none());
    }

    #[test]
    fn session_dialog_forks_selected_session_only_when_supported_unmodified_and_settled() {
        let mut app = app();
        app.session_choices = ["newer", "older"]
            .into_iter()
            .map(|id| kit_core::session::CatalogEntry {
                additional_directories: Vec::new(),
                id: id.into(),
                title: Some(format!("{id} title")),
                preview: None,
                is_subagent: false,
                updated_at: 0,
                session_incarnation: None,
                forked_from: None,
                forked_from_incarnation: None,
            })
            .collect();
        app.session_dialog = Some(super::SessionDialog {
            selected: 1,
            rename: None,
        });

        assert!(matches!(
            app.handle_key(press(KeyCode::Char('f'))),
            Action::None
        ));
        assert!(app.session_dialog.is_some());

        app.can_fork = true;
        for modifiers in [
            KeyModifiers::CONTROL,
            KeyModifiers::ALT,
            KeyModifiers::SUPER,
        ] {
            assert!(matches!(
                app.handle_key(KeyEvent::new(KeyCode::Char('f'), modifiers)),
                Action::None
            ));
            assert!(app.session_dialog.is_some());
        }

        // Unsettled turn or pending prompt blocks forking from the picker.
        app.phase = Phase::Working;
        assert!(matches!(
            app.handle_key(press(KeyCode::Char('f'))),
            Action::None
        ));
        assert!(app.session_dialog.is_some());

        app.phase = Phase::Idle;
        app.pending_prompts.push_back(super::PendingPrompt {
            id: super::super::wire::RequestId::Number(1),
            prompt: super::SubmittedPrompt {
                text: "in flight".into(),
                attachments: Vec::new(),
            },
            delivery: None,
            status: super::PendingPromptStatus::Waiting,
        });
        assert!(matches!(
            app.handle_key(press(KeyCode::Char('f'))),
            Action::None
        ));
        assert!(app.session_dialog.is_some());
        app.pending_prompts.clear();

        assert!(matches!(
            app.handle_key(press(KeyCode::Char('f'))),
            Action::Fork {
                session_id: Some(id),
                cursor_id: None,
                prompt: None,
                command_draft: None,
            } if id == "older"
        ));
        assert!(app.session_dialog.is_none());

        // Startup --fork picker maps Enter to Action::Fork.
        app.session_picker_fork_on_enter = true;
        app.session_dialog = Some(super::SessionDialog {
            selected: 0,
            rename: None,
        });
        assert!(matches!(
            app.handle_key(press(KeyCode::Enter)),
            Action::Fork {
                session_id: Some(id),
                cursor_id: None,
                prompt: None,
                command_draft: None,
            } if id == "newer"
        ));
    }

    #[test]
    fn fork_slash_command_requires_capability_settled_state_and_preserves_attachments() {
        let mut app = app();
        app.paste("/fork try plan B");
        assert!(matches!(
            app.handle_key(press(KeyCode::Enter)),
            Action::None
        ));
        assert!(
            app.toast
                .as_ref()
                .is_some_and(|(toast, _)| toast.contains("does not support session forking"))
        );
        assert_eq!(app.editor.text(), "/fork try plan B");

        app.can_fork = true;
        app.phase = Phase::Working;
        app.editor.clear();
        app.paste("/fork");
        assert!(matches!(
            app.handle_key(press(KeyCode::Enter)),
            Action::None
        ));
        assert_eq!(
            app.toast.as_ref().map(|(toast, _)| toast.as_str()),
            Some("commands are available only while idle")
        );

        app.phase = Phase::Idle;
        app.pending_prompts.push_back(super::PendingPrompt {
            id: super::super::wire::RequestId::Number(1),
            prompt: super::SubmittedPrompt {
                text: "still pending".into(),
                attachments: Vec::new(),
            },
            delivery: None,
            status: super::PendingPromptStatus::Waiting,
        });
        app.editor.clear();
        app.paste("/fork later");
        assert!(matches!(
            app.handle_key(press(KeyCode::Enter)),
            Action::None
        ));
        assert_eq!(app.editor.text(), "/fork later");
        app.pending_prompts.clear();

        app.editor.clear();
        app.attachments.push(super::Attachment {
            placeholder: "[Image #1]".into(),
            path: PathBuf::from("/tmp/img.png"),
            kind: super::AttachmentKind::Image,
            mime_type: "image/png",
            size: 12,
            temporary: None,
            inline_data: None,
        });
        app.paste("/fork describe [Image #1]");
        assert!(matches!(
            app.handle_key(press(KeyCode::Enter)),
            Action::Fork {
                session_id: None,
                cursor_id: None,
                prompt: Some(prompt),
                command_draft: Some(draft),
            } if prompt.text == "describe [Image #1]"
                && prompt.attachments.len() == 1
                && draft == "/fork describe [Image #1]"
        ));
    }

    #[test]
    fn cursor_updates_apply_patch_semantics_without_dirtying_transcript_cache() {
        let mut app = app();
        app.apply(Update::UserMessage {
            id: "u1".into(),
            text: "first question".into(),
            images: Vec::new(),
            append: false,
        });
        app.apply(Update::AgentMessage {
            id: "a1".into(),
            text: "first answer".into(),
            append: false,
        });
        app.apply(Update::ToolStarted {
            id: "t1".into(),
            title: "run tests".into(),
            kind: ToolKind::Execute,
            script: None,
            backgrounded: false,
        });
        app.apply(Update::ToolPatched {
            id: "t1".into(),
            title: None,
            kind: None,
            status: Some(ToolCallStatus::Completed),
            script: None,
            output: None,
            images: None,
            append_output: false,
            intent: None,
            backgrounded: false,
        });
        app.transcript_dirty.clear();

        // Anchorless unknown cursor is ignored.
        app.apply(Update::SessionCursor {
            cursor_id: "orphan".into(),
            anchor: None,
            forkable: Some(true),
        });
        assert!(app.session_cursors.is_empty());

        app.apply(Update::SessionCursor {
            cursor_id: "cur-u1".into(),
            anchor: Some(super::ForkCursorAnchor::BeforeUserMessage("u1".into())),
            forkable: Some(true),
        });
        app.apply(Update::SessionCursor {
            cursor_id: "cur-a1".into(),
            anchor: Some(super::ForkCursorAnchor::AfterAgentMessage("a1".into())),
            forkable: Some(true),
        });
        app.apply(Update::SessionCursor {
            cursor_id: "cur-t1".into(),
            anchor: Some(super::ForkCursorAnchor::AfterToolCall("t1".into())),
            forkable: Some(true),
        });
        assert!(
            app.transcript_dirty.is_empty(),
            "cursor updates must never invalidate transcript render cache"
        );

        // Undefined capabilities (None) preserves existing forkability.
        app.apply(Update::SessionCursor {
            cursor_id: "cur-u1".into(),
            anchor: None,
            forkable: None,
        });
        assert!(app.session_cursors[0].forkable);

        // Explicit revocation clears forkability.
        app.apply(Update::SessionCursor {
            cursor_id: "cur-a1".into(),
            anchor: None,
            forkable: Some(false),
        });
        assert!(!app.session_cursors[1].forkable);

        let all_dialog = super::ForkPointDialog {
            filter: super::ForkPointFilter::All,
            query: String::new(),
            selected: 0,
            selected_cursor_id: None,
            parked_draft: None,
        };
        let ids: Vec<String> = app
            .fork_point_candidates(&all_dialog)
            .into_iter()
            .map(|c| c.cursor_id)
            .collect();
        assert_eq!(ids, vec!["cur-u1", "cur-t1"]);

        app.begin_session(super::SessionPresentation::Conversation);
        assert!(app.session_cursors.is_empty());
        assert!(app.fork_point_dialog.is_none());
        assert!(app.pending_fork_checkout.is_none());
    }

    #[test]
    fn branch_command_opens_picker_filters_and_handles_provisional_checkout() {
        let mut app = app();
        app.paste("/branch");
        assert!(matches!(
            app.handle_key(press(KeyCode::Enter)),
            Action::None
        ));
        assert!(
            app.toast
                .as_ref()
                .is_some_and(|(t, _)| t.contains("does not support session forking"))
        );

        app.can_fork = true;
        app.editor.clear();
        app.paste("/branch");
        assert!(matches!(
            app.handle_key(press(KeyCode::Enter)),
            Action::None
        ));
        assert!(
            app.toast
                .as_ref()
                .is_some_and(|(t, _)| t.contains("no earlier branch points"))
        );
        assert!(app.fork_point_dialog.is_none());

        app.apply(Update::UserMessage {
            id: "u1".into(),
            text: "implement parser".into(),
            images: Vec::new(),
            append: false,
        });
        app.apply(Update::AgentMessage {
            id: "a1".into(),
            text: "parser implemented".into(),
            append: false,
        });
        app.apply(Update::UserMessage {
            id: "u2".into(),
            text: "add benchmarks".into(),
            images: Vec::new(),
            append: false,
        });
        app.apply(Update::SessionCursor {
            cursor_id: "cur-u1".into(),
            anchor: Some(super::ForkCursorAnchor::BeforeUserMessage("u1".into())),
            forkable: Some(true),
        });
        app.apply(Update::SessionCursor {
            cursor_id: "cur-a1".into(),
            anchor: Some(super::ForkCursorAnchor::AfterAgentMessage("a1".into())),
            forkable: Some(true),
        });
        app.apply(Update::SessionCursor {
            cursor_id: "cur-u2".into(),
            anchor: Some(super::ForkCursorAnchor::BeforeUserMessage("u2".into())),
            forkable: Some(true),
        });

        let mut now = Instant::now();
        let mut step_key = |app: &mut App, key: KeyEvent| {
            now += Duration::from_secs(1);
            app.handle_key_at(key, now)
        };

        // Open /branch: defaults to Prompts filter with newest prompt selected.
        app.paste("/branch");
        assert!(matches!(
            step_key(&mut app, press(KeyCode::Enter)),
            Action::None
        ));
        let dialog = app.fork_point_dialog.as_ref().expect("fork point dialog");
        assert_eq!(dialog.filter, super::ForkPointFilter::Prompts);
        assert_eq!(dialog.selected, 1);

        // Typing filters to matching prompt; Backspace restores; Tab switches to All.
        step_key(&mut app, press(KeyCode::Char('p')));
        step_key(&mut app, press(KeyCode::Char('a')));
        let dialog = app.fork_point_dialog.as_ref().unwrap();
        assert_eq!(app.fork_point_candidates(dialog).len(), 1);
        assert_eq!(app.fork_point_candidates(dialog)[0].cursor_id, "cur-u1");

        // Selecting BeforeUserMessage enters provisional checkout without creating a session.
        assert!(matches!(
            step_key(&mut app, press(KeyCode::Enter)),
            Action::None
        ));
        assert!(app.fork_point_dialog.is_none());
        assert_eq!(
            app.pending_fork_checkout
                .as_ref()
                .map(|p| p.cursor_id.as_str()),
            Some("cur-u1")
        );
        assert_eq!(app.editor.text(), "implement parser");

        // Esc cancels provisional checkout with zero fork action and restores parked draft.
        assert!(matches!(
            step_key(&mut app, press(KeyCode::Esc)),
            Action::None
        ));
        assert!(app.pending_fork_checkout.is_none());
        assert_eq!(app.editor.text(), "");

        // Re-enter provisional checkout with a parked attachment, edit text, and press Enter.
        app.attachments.push(super::Attachment {
            placeholder: "[Image #1]".into(),
            path: PathBuf::from("/tmp/parked.png"),
            kind: super::AttachmentKind::Image,
            mime_type: "image/png",
            size: 16,
            temporary: None,
            inline_data: None,
        });
        app.enter_provisional_fork_checkout(
            "cur-u2".into(),
            "add benchmarks".into(),
            "add benchmarks".into(),
            Vec::new(),
            None,
            None,
        );
        assert!(
            app.attachments.is_empty(),
            "parked attachments must not leak into edited earlier prompt"
        );
        app.editor.insert_str(" for parser");
        assert!(matches!(
            step_key(&mut app, press(KeyCode::Enter)),
            Action::Fork {
                session_id: None,
                cursor_id: Some(cid),
                prompt: Some(prompt),
                command_draft: None,
            } if cid == "cur-u2" && prompt.text == "add benchmarks for parser"
        ));
        // Pending checkout stays active until reset_for_fork succeeds (so RPC errors can retry/cancel).
        assert!(app.pending_fork_checkout.is_some());
        // Cancelling after a failed fork restores the parked attachment cleanly.
        assert!(matches!(
            step_key(&mut app, press(KeyCode::Esc)),
            Action::None
        ));
        assert_eq!(app.attachments.len(), 1);
        assert_eq!(app.attachments[0].placeholder, "[Image #1]");

        // Selecting AfterAgentMessage forks immediately at that cursor.
        app.editor.clear();
        app.paste("/branch");
        step_key(&mut app, press(KeyCode::Enter));
        step_key(&mut app, press(KeyCode::Tab)); // All points: cur-u1, cur-a1, cur-u2
        step_key(&mut app, press(KeyCode::Up)); // select cur-a1
        assert!(matches!(
            step_key(&mut app, press(KeyCode::Enter)),
            Action::Fork {
                session_id: None,
                cursor_id: Some(cid),
                prompt: None,
                command_draft: None,
            } if cid == "cur-a1"
        ));

        // Revoking an unmodified checkout auto-cancels and restores parked draft.
        app.enter_provisional_fork_checkout(
            "cur-u1".into(),
            "implement parser".into(),
            "implement parser".into(),
            Vec::new(),
            None,
            None,
        );
        app.apply(Update::SessionCursor {
            cursor_id: "cur-u1".into(),
            anchor: None,
            forkable: Some(false),
        });
        assert!(app.pending_fork_checkout.is_none());
        assert!(
            app.toast
                .as_ref()
                .is_some_and(|(t, _)| t.contains("no longer available"))
        );
    }

    #[test]
    fn checkout_handles_slash_prompts_images_stashed_draft_revocation_paste_and_full_search() {
        let mut now = Instant::now();
        let mut step = |app: &mut App, key: KeyEvent| {
            now += Duration::from_secs(1);
            app.handle_key_at(key, now)
        };

        // 1. Checked-out prompt starting with a local slash command submits literally to the fork.
        let mut app = app();
        app.can_fork = true;
        app.enter_provisional_fork_checkout(
            "cur-u1".into(),
            "/clear keep this literal".into(),
            "/clear keep this literal".into(),
            Vec::new(),
            Some("parked".into()),
            None,
        );
        assert!(app.command_completions().is_empty());
        assert!(matches!(
            step(&mut app, press(KeyCode::Enter)),
            Action::Fork {
                session_id: None,
                cursor_id: Some(cid),
                prompt: Some(prompt),
                command_draft: None,
            } if cid == "cur-u1" && prompt.text == "/clear keep this literal"
        ));

        // 2. Esc cancels checkout before cancelling an unrelated active turn.
        app.phase = Phase::Working;
        assert!(matches!(step(&mut app, press(KeyCode::Esc)), Action::None));
        assert!(app.pending_fork_checkout.is_none());
        assert_eq!(app.editor.text(), "parked");
        app.phase = Phase::Idle;

        // 3. Revoking an edited checkout keeps branch mode, blocks Enter, and lets Esc restore.
        app.editor.clear();
        app.paste("original draft");
        app.enter_provisional_fork_checkout(
            "cur-u1".into(),
            "first".into(),
            "first".into(),
            Vec::new(),
            None,
            None,
        );
        app.editor.insert_str(" revised");
        app.apply(Update::SessionCursor {
            cursor_id: "cur-u1".into(),
            anchor: None,
            forkable: Some(false),
        });
        assert!(
            app.pending_fork_checkout
                .as_ref()
                .is_some_and(|p| p.revoked)
        );
        assert!(matches!(
            step(&mut app, press(KeyCode::Enter)),
            Action::None
        ));
        assert!(matches!(step(&mut app, press(KeyCode::Esc)), Action::None));
        assert!(app.pending_fork_checkout.is_none());
        assert_eq!(app.editor.text(), "original draft");

        // 4. Historical images are restored as attachments on checkout, and markdown links unwrapped.
        let mut img_app = super::super::app::tests::app();
        img_app.can_fork = true;
        let image = super::UserImage::with_source(
            "iVBORw0KGgo=".into(),
            "image/png".into(),
            0,
            Some("file:///tmp/shot.png".into()),
        )
        .expect("valid user image");
        img_app.apply(Update::UserMessage {
            id: "u-img".into(),
            text: "Describe [Image #1](file:///tmp/shot.png)".into(),
            images: vec![image],
            append: false,
        });
        img_app.apply(Update::SessionCursor {
            cursor_id: "cur-img".into(),
            anchor: Some(super::ForkCursorAnchor::BeforeUserMessage("u-img".into())),
            forkable: Some(true),
        });
        img_app.paste("/branch");
        step(&mut img_app, press(KeyCode::Enter));
        step(&mut img_app, press(KeyCode::Enter));
        assert_eq!(img_app.editor.text(), "Describe [Image #1]");
        assert_eq!(img_app.attachments.len(), 1);
        assert!(matches!(
            step(&mut img_app, press(KeyCode::Enter)),
            Action::Fork {
                session_id: None,
                cursor_id: Some(cid),
                prompt: Some(prompt),
                command_draft: None,
            } if cid == "cur-img" && prompt.attachments.len() == 1
        ));

        // 4b. URI-less image on line 1 must not strip an unrelated Markdown link on line 0.
        let link = "See [Image #9](https://example.com/reference)";
        let uri_less = super::UserImage::new("iVBORw0KGgo=".into(), "image/png".into(), 1)
            .expect("valid uri-less image");
        let user_with_ref_link = super::UserMessage {
            text: format!("{link}\n[Image #1]"),
            images: vec![uri_less],
        };
        let (restored_text, restored_attachments, _) =
            img_app.restore_historical_user_prompt(&user_with_ref_link);
        assert!(
            restored_text.starts_with(link),
            "unrelated markdown link must remain intact: {restored_text}"
        );
        assert_eq!(restored_attachments.len(), 1);
        assert_eq!(restored_attachments[0].placeholder, "[Image #1]");

        // 5. Recalling /branch over an unsent draft preserves that draft across checkout cancel.
        let mut recall_app = super::super::app::tests::app();
        recall_app.can_fork = true;
        let long_text = format!("{}\n\nparser target", "setup ".repeat(40));
        recall_app.apply(Update::UserMessage {
            id: "u-long".into(),
            text: long_text,
            images: Vec::new(),
            append: false,
        });
        recall_app.apply(Update::SessionCursor {
            cursor_id: "cur-long".into(),
            anchor: Some(super::ForkCursorAnchor::BeforeUserMessage("u-long".into())),
            forkable: Some(true),
        });
        // Full-text search matches beyond the 160-character preview cutoff.
        recall_app.open_fork_point_dialog(Some("parser target"), None);
        assert_eq!(
            recall_app
                .fork_point_candidates(recall_app.fork_point_dialog.as_ref().unwrap())
                .len(),
            1
        );
        recall_app.fork_point_dialog = None;

        recall_app.editor.remember("/branch".into());
        recall_app.paste("unfinished draft");
        step(&mut recall_app, press(KeyCode::Up));
        assert_eq!(recall_app.editor.text(), "/branch");
        step(&mut recall_app, press(KeyCode::Enter));
        step(&mut recall_app, press(KeyCode::Enter));
        assert!(recall_app.pending_fork_checkout.is_some());
        step(&mut recall_app, press(KeyCode::Esc));
        assert_eq!(recall_app.editor.text(), "unfinished draft");

        // 6. Picker ignores pasted Enter and preserves paste timing across checkout transition.
        let mut paste_app = super::super::app::tests::app();
        paste_app.can_fork = true;
        paste_app.apply(Update::AgentMessage {
            id: "a-p".into(),
            text: "parser reply".into(),
            append: false,
        });
        paste_app.apply(Update::SessionCursor {
            cursor_id: "cur-p".into(),
            anchor: Some(super::ForkCursorAnchor::AfterAgentMessage("a-p".into())),
            forkable: Some(true),
        });
        paste_app.open_fork_point_dialog(None, None);
        let t = Instant::now();
        paste_app.handle_key_at(press(KeyCode::Char('p')), t);
        let burst = paste_app.handle_key_at(press(KeyCode::Enter), t + Duration::from_millis(1));
        assert!(matches!(burst, Action::None));
        assert!(paste_app.fork_point_dialog.is_some());

        // 7. Selection stays locked to cursor ID when an earlier cursor is revoked,
        //    and refuses to silently fork a neighbor if the selected cursor itself disappears.
        let mut stable_app = super::super::app::tests::app();
        stable_app.can_fork = true;
        for id in ["a", "b", "c"] {
            stable_app.apply(Update::AgentMessage {
                id: id.into(),
                text: format!("reply {id}"),
                append: false,
            });
            stable_app.apply(Update::SessionCursor {
                cursor_id: format!("cur-{id}"),
                anchor: Some(super::ForkCursorAnchor::AfterAgentMessage(id.into())),
                forkable: Some(true),
            });
        }
        stable_app.open_fork_point_dialog(None, None);
        step(&mut stable_app, press(KeyCode::Up)); // select cur-b
        stable_app.apply(Update::SessionCursor {
            cursor_id: "cur-a".into(),
            anchor: None,
            forkable: Some(false),
        });
        assert!(matches!(
            step(&mut stable_app, press(KeyCode::Enter)),
            Action::Fork {
                cursor_id: Some(cid),
                ..
            } if cid == "cur-b"
        ));

        // Now revoke the selected cursor itself: Enter must not fork cur-c.
        stable_app.open_fork_point_dialog(None, None);
        step(&mut stable_app, press(KeyCode::Up)); // select cur-b
        stable_app.apply(Update::SessionCursor {
            cursor_id: "cur-b".into(),
            anchor: None,
            forkable: Some(false),
        });
        assert!(matches!(
            step(&mut stable_app, press(KeyCode::Enter)),
            Action::None
        ));
        assert!(stable_app.fork_point_dialog.is_some());

        // 8. A successful provisional fork preserves the parked draft and its
        //    attachments as a recoverable draft across reset_for_fork.
        let mut commit_app = super::super::app::tests::app();
        commit_app.can_fork = true;
        commit_app.start_session("source".into());
        commit_app.paste("parked draft [Image #1]");
        commit_app.attachments.push(super::Attachment {
            placeholder: "[Image #1]".into(),
            path: PathBuf::from("/tmp/parked-commit.png"),
            kind: super::AttachmentKind::Image,
            mime_type: "image/png",
            size: 24,
            temporary: None,
            inline_data: None,
        });
        commit_app.enter_provisional_fork_checkout(
            "cur-u1".into(),
            "earlier".into(),
            "earlier revised".into(),
            Vec::new(),
            None,
            None,
        );
        assert!(matches!(
            step(&mut commit_app, press(KeyCode::Enter)),
            Action::Fork {
                cursor_id: Some(cid),
                prompt: Some(prompt),
                ..
            } if cid == "cur-u1" && prompt.text == "earlier revised"
        ));
        commit_app.reset_for_fork("fork-1".into());
        assert!(commit_app.pending_fork_checkout.is_none());
        assert_eq!(commit_app.pending_prompts.len(), 1);
        assert!(commit_app.pending_prompts[0].status.is_draft());
        assert_eq!(
            commit_app.pending_prompts[0].prompt.text,
            "parked draft [Image #1]"
        );
        assert_eq!(commit_app.pending_prompts[0].prompt.attachments.len(), 1);
        // Recalling the preserved draft via F2 + Enter restores text and attachment.
        step(&mut commit_app, press(KeyCode::F(2)));
        step(&mut commit_app, press(KeyCode::Enter));
        assert_eq!(commit_app.editor.text(), "parked draft [Image #1]");
        assert_eq!(commit_app.attachments.len(), 1);
        assert_eq!(commit_app.attachments[0].placeholder, "[Image #1]");

        // 9. Branching directly from a reply after recalling /branch over a draft
        //    with a temporary clipboard image keeps both the draft and image alive.
        let mut direct_app = super::super::app::tests::app();
        direct_app.can_fork = true;
        direct_app.start_session("source".into());
        direct_app.apply(Update::AgentMessage {
            id: "a-direct".into(),
            text: "reply to branch after".into(),
            append: false,
        });
        direct_app.apply(Update::SessionCursor {
            cursor_id: "cur-direct".into(),
            anchor: Some(super::ForkCursorAnchor::AfterAgentMessage(
                "a-direct".into(),
            )),
            forkable: Some(true),
        });
        direct_app.editor.remember("/branch".into());
        let (mut temp_file, temp_path) = super::super::attachment::create_private_png().unwrap();
        std::io::Write::write_all(&mut temp_file, b"\x89PNG\r\n\x1a\n").unwrap();
        drop(temp_file);
        let temp_owned = super::super::attachment::own_temp_path(temp_path);
        let saved_path = temp_owned.path().to_path_buf();
        direct_app.attach_attachment(super::Attachment::clipboard_image(temp_owned, 8));
        direct_app.paste(" inspect this");
        let draft_before = direct_app.editor.text().to_owned();
        step(&mut direct_app, press(KeyCode::Up));
        assert_eq!(direct_app.editor.text(), "/branch");
        step(&mut direct_app, press(KeyCode::Enter)); // opens picker (All: cur-direct)
        assert!(matches!(
            step(&mut direct_app, press(KeyCode::Enter)),
            Action::Fork {
                cursor_id: Some(cid),
                prompt: None,
                ..
            } if cid == "cur-direct"
        ));
        direct_app.reset_for_fork("fork-direct".into());
        direct_app.sync_fork_attachment_watermarks();
        assert_eq!(direct_app.editor.text(), draft_before);
        assert_eq!(direct_app.attachments.len(), 1);
        assert_eq!(direct_app.attachments[0].placeholder, "[Image #1]");
        assert!(
            saved_path.exists(),
            "temporary clipboard image must survive direct fork reset"
        );

        // 10. Rejecting a recalled /branch (!can_fork or unsettled prompts)
        //     leaves the history stash intact so Down recovers the unsent draft.
        for unsettled in [false, true] {
            let mut rejected_app = super::super::app::tests::app();
            rejected_app.can_fork = unsettled;
            if unsettled {
                rejected_app
                    .pending_prompts
                    .push_back(super::PendingPrompt {
                        id: super::super::wire::RequestId::Number(1),
                        prompt: super::SubmittedPrompt {
                            text: "in flight".into(),
                            attachments: Vec::new(),
                        },
                        delivery: None,
                        status: super::PendingPromptStatus::Waiting,
                    });
            }
            rejected_app.editor.remember("/branch".into());
            rejected_app.paste("unsent draft");
            step(&mut rejected_app, press(KeyCode::Up));
            assert_eq!(rejected_app.editor.text(), "/branch");
            assert!(matches!(
                step(&mut rejected_app, press(KeyCode::Enter)),
                Action::None
            ));
            step(&mut rejected_app, press(KeyCode::Down));
            assert_eq!(rejected_app.editor.text(), "unsent draft");
        }

        // 11. F2 draft recall is blocked during provisional checkout so cancelling
        //     the branch cannot erase a recoverable queued draft.
        let mut f2_app = super::super::app::tests::app();
        f2_app.can_fork = true;
        f2_app.pending_prompts.push_back(super::PendingPrompt {
            id: super::super::wire::RequestId::Number(9),
            prompt: super::SubmittedPrompt {
                text: "recoverable draft".into(),
                attachments: Vec::new(),
            },
            delivery: None,
            status: super::PendingPromptStatus::Draft,
        });
        f2_app.paste("parked draft");
        f2_app.enter_provisional_fork_checkout(
            "cur-u1".into(),
            "earlier".into(),
            "earlier".into(),
            Vec::new(),
            None,
            None,
        );
        step(
            &mut f2_app,
            KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL),
        );
        step(&mut f2_app, press(KeyCode::F(2)));
        step(&mut f2_app, press(KeyCode::Enter));
        step(&mut f2_app, press(KeyCode::Esc)); // exit queue focus
        step(&mut f2_app, press(KeyCode::Esc)); // cancel checkout
        assert_eq!(f2_app.editor.text(), "parked draft");
        assert!(
            f2_app
                .pending_prompts
                .iter()
                .any(|p| p.prompt.text == "recoverable draft"),
            "recoverable draft must remain intact in pending_prompts"
        );
    }

    #[test]
    fn reset_for_fork_preserves_drafts_and_keeps_replayed_attachment_numbers_distinct() {
        let mut app = app();
        app.start_session("source".into());
        app.pending_prompts.push_back(super::PendingPrompt {
            id: super::super::wire::RequestId::Number(1),
            prompt: super::SubmittedPrompt {
                text: "recoverable draft".into(),
                attachments: Vec::new(),
            },
            delivery: None,
            status: super::PendingPromptStatus::Draft,
        });
        app.reset_for_fork("fork-1".into());
        assert_eq!(app.session_id.as_deref(), Some("fork-1"));
        assert_eq!(app.pending_prompts.len(), 1);
        assert!(app.phase == Phase::Idle);
        assert!(app.child_sessions.is_empty());

        // Replaying a user message with [Image #1](file://...) advances the attachment watermark.
        app.apply(Update::UserMessage {
            id: "u1".into(),
            text: "see [Image #1](file:///tmp/img.png)".into(),
            images: Vec::new(),
            append: false,
        });
        app.sync_fork_attachment_watermarks();
        app.attach(
            PathBuf::from("/tmp/next.png"),
            "image/png",
            super::AttachmentKind::Image,
            10,
        );
        assert!(app.editor.text().contains("[Image #2]"));
    }

    #[test]
    fn arrange_session_lineage_groups_forks_newest_first_and_handles_orphans_and_cycles() {
        let entry = |id: &str, updated_at: u64, forked_from: Option<&str>| {
            kit_core::session::CatalogEntry {
                id: id.into(),
                title: Some(id.into()),
                preview: None,
                is_subagent: false,
                additional_directories: Vec::new(),
                updated_at,
                session_incarnation: Some(format!("inc-{id}")),
                forked_from: forked_from.map(str::to_owned),
                forked_from_incarnation: forked_from.map(|parent| format!("inc-{parent}")),
            }
        };
        let (ordered, rows) = super::arrange_session_lineage(vec![
            entry("fork-new", 500, Some("root-old")),
            entry("solo", 400, None),
            entry("orphan", 300, Some("deleted-parent")),
            entry("fork-older", 200, Some("root-old")),
            entry("root-old", 100, None),
        ]);
        let summary: Vec<(&str, &str, Option<&str>)> = ordered
            .iter()
            .zip(rows.iter())
            .map(|(e, r)| (e.id.as_str(), r.prefix.as_str(), r.orphan_parent.as_deref()))
            .collect();
        assert_eq!(
            summary,
            vec![
                ("root-old", "", None),
                ("fork-new", "├─ ", None),
                ("fork-older", "└─ ", None),
                ("solo", "", None),
                ("orphan", "", Some("deleted-parent")),
            ]
        );

        // Cycles break cleanly and never surface the rejected edge as an orphan link.
        let (cyclic, cyclic_rows) = super::arrange_session_lineage(vec![
            entry("a", 200, Some("b")),
            entry("b", 100, Some("a")),
        ]);
        assert_eq!(cyclic.len(), 2);
        assert_eq!(cyclic_rows.len(), 2);
        assert!(cyclic_rows.iter().all(|row| row.orphan_parent.is_none()));
        assert!(
            cyclic_rows
                .iter()
                .all(|row| row.unverified_parent.is_none())
        );

        // A replacement session reusing an explicit ID does not adopt old forks.
        let mut replacement = entry("project", 500, None);
        replacement.session_incarnation = Some("inc-new".into());
        let mut old_fork = entry("fork-1", 400, Some("project"));
        old_fork.session_incarnation = Some("inc-fork".into());
        old_fork.forked_from_incarnation = Some("inc-old".into());
        let (replaced, replaced_rows) = super::arrange_session_lineage(vec![replacement, old_fork]);
        assert_eq!(replaced[0].id, "project");
        assert_eq!(replaced[1].id, "fork-1");
        assert_eq!(replaced_rows[1].prefix, "");
        assert_eq!(replaced_rows[1].orphan_parent.as_deref(), Some("project"));

        // Two missing incarnations (e.g. v8 replacement reusing a legacy parent ID)
        // stay unverified at depth 0 instead of drawing a confirmed parent-child edge.
        let legacy_replacement = kit_core::session::CatalogEntry {
            id: "project".into(),
            title: Some("Replacement".into()),
            preview: None,
            is_subagent: false,
            additional_directories: Vec::new(),
            updated_at: 500,
            session_incarnation: None,
            forked_from: None,
            forked_from_incarnation: None,
        };
        let legacy_fork = kit_core::session::CatalogEntry {
            id: "branch".into(),
            title: Some("Branch".into()),
            preview: None,
            is_subagent: false,
            additional_directories: Vec::new(),
            updated_at: 400,
            session_incarnation: Some("inc-branch".into()),
            forked_from: Some("project".into()),
            forked_from_incarnation: None,
        };
        let (legacy_ordered, legacy_rows) =
            super::arrange_session_lineage(vec![legacy_replacement, legacy_fork]);
        let branch_pos = legacy_ordered
            .iter()
            .position(|entry| entry.id == "branch")
            .unwrap();
        assert_eq!(legacy_rows[branch_pos].depth, 0);
        assert_eq!(legacy_rows[branch_pos].prefix, "");
        assert_eq!(legacy_rows[branch_pos].orphan_parent, None);
        assert_eq!(
            legacy_rows[branch_pos].unverified_parent.as_deref(),
            Some("project")
        );

        // Capped descendants remain distinguishable from siblings at the cap boundary.
        let deep = vec![
            entry("r0", 10, None),
            entry("r1", 20, Some("r0")),
            entry("r2", 30, Some("r1")),
            entry("r3", 40, Some("r2")),
            entry("fork", 60, Some("r3")),
            entry("child", 70, Some("fork")),
            entry("sibling", 50, Some("r3")),
        ];
        let (deep_ordered, deep_rows) = super::arrange_session_lineage(deep);
        let child_pos = deep_ordered.iter().position(|e| e.id == "child").unwrap();
        let sibling_pos = deep_ordered.iter().position(|e| e.id == "sibling").unwrap();
        assert!(
            deep_rows[child_pos].prefix.contains("…+1 "),
            "{:?}",
            deep_rows[child_pos]
        );
        assert_eq!(deep_rows[child_pos].capped_parent.as_deref(), Some("fork"));
        assert!(!deep_rows[sibling_pos].prefix.contains("…+"));
        assert_eq!(deep_rows[sibling_pos].capped_parent, None);

        // Deep fork chains run iteratively without overflowing the stack.
        let mut chain = Vec::with_capacity(5_000);
        chain.push(entry("s-0", 1, None));
        for idx in 1..5_000_usize {
            let parent = format!("s-{}", idx - 1);
            chain.push(entry(&format!("s-{idx}"), (idx + 1) as u64, Some(&parent)));
        }
        let (chain_ordered, chain_rows) = super::arrange_session_lineage(chain);
        assert_eq!(chain_ordered.len(), 5_000);
        assert_eq!(chain_rows.len(), 5_000);
        assert_eq!(chain_ordered[0].id, "s-0");
        assert_eq!(chain_ordered[4_999].id, "s-4999");
        assert_eq!(chain_rows[4_999].capped_parent.as_deref(), Some("s-4998"));
    }

    #[test]
    fn session_dialog_renames_in_place_and_preserves_selection() {
        let mut app = app();
        app.start_session("older".into());
        app.session_choices = ["newer", "older"]
            .into_iter()
            .map(|id| kit_core::session::CatalogEntry {
                additional_directories: Vec::new(),
                id: id.into(),
                title: Some(format!("{id} title")),
                preview: None,
                is_subagent: false,
                updated_at: 0,
                session_incarnation: None,
                forked_from: None,
                forked_from_incarnation: None,
            })
            .collect();
        app.session_dialog = Some(super::SessionDialog {
            selected: 1,
            rename: None,
        });

        assert!(matches!(
            app.handle_key(press(KeyCode::Char('R'))),
            Action::None
        ));
        app.apply(Update::SessionTitle {
            session_id: "older".into(),
            title: Some("Generated".into()),
        });
        assert_eq!(app.session_title().as_deref(), Some("Generated"));
        app.paste("OAuth bug");
        assert!(matches!(
            app.handle_key(press(KeyCode::Enter)),
            Action::RenameSession { session_id, display_name: Some(name) }
                if session_id == "older" && name == "OAuth bug"
        ));
        assert_eq!(app.session_dialog.as_ref().unwrap().selected, 1);
        assert!(matches!(
            app.session_dialog.as_ref().unwrap().rename,
            Some(super::SessionRename::Saving)
        ));
        assert!(matches!(
            app.handle_key(press(KeyCode::Char('r'))),
            Action::None
        ));

        app.apply(Update::SessionRenamed {
            session_id: "older".into(),
            display_name: Some("OAuth bug".into()),
            result: Ok(Some("OAuth bug".into())),
        });
        assert_eq!(app.session_dialog.as_ref().unwrap().selected, 1);
        assert_eq!(app.session_choices[1].title.as_deref(), Some("OAuth bug"));
        assert_eq!(app.session_title().as_deref(), Some("OAuth bug"));

        app.session_dialog.as_mut().unwrap().rename = Some(super::SessionRename::Saving);
        app.apply(Update::SessionRenamed {
            session_id: "older".into(),
            display_name: Some("Retry me".into()),
            result: Err("disk full".into()),
        });
        assert!(matches!(
            app.session_dialog.as_ref().unwrap().rename.as_ref(),
            Some(super::SessionRename::Editing(input)) if input == "Retry me"
        ));
    }

    #[test]
    fn session_dialog_confirms_clear_and_preserves_newer_title() {
        let mut app = app();
        app.start_session("saved".into());
        app.session_choices = vec![kit_core::session::CatalogEntry {
            additional_directories: Vec::new(),
            id: "saved".into(),
            title: Some("Manual".into()),
            preview: None,
            is_subagent: false,
            updated_at: 0,
            session_incarnation: None,
            forked_from: None,
            forked_from_incarnation: None,
        }];
        app.session_dialog = Some(super::SessionDialog {
            selected: 0,
            rename: Some(super::SessionRename::Editing(String::new())),
        });

        assert!(matches!(
            app.handle_key(press(KeyCode::Enter)),
            Action::None
        ));
        assert!(matches!(
            app.session_dialog.as_ref().unwrap().rename,
            Some(super::SessionRename::ConfirmClear)
        ));
        app.last_key = None;
        assert!(matches!(app.handle_key(press(KeyCode::Esc)), Action::None));
        assert!(matches!(
            app.session_dialog.as_ref().unwrap().rename,
            Some(super::SessionRename::Editing(_))
        ));
        app.last_key = None;
        app.handle_key(press(KeyCode::Enter));
        app.last_key = None;
        assert!(matches!(
            app.handle_key(press(KeyCode::Enter)),
            Action::RenameSession { session_id, display_name: None } if session_id == "saved"
        ));
        app.apply(Update::SessionTitle {
            session_id: "saved".into(),
            title: Some("Generated".into()),
        });
        app.apply(Update::SessionRenamed {
            session_id: "saved".into(),
            display_name: None,
            result: Ok(Some("Original excerpt".into())),
        });
        assert!(app.session_dialog.as_ref().unwrap().rename.is_none());
        assert_eq!(app.session_title().as_deref(), Some("Generated"));
        assert_eq!(app.session_choices[0].title.as_deref(), Some("Generated"));
    }

    #[test]
    fn session_rename_backspace_removes_a_complete_grapheme() {
        let mut app = app();
        app.session_dialog = Some(super::SessionDialog {
            selected: 0,
            rename: Some(super::SessionRename::Editing("e\u{301} 👨‍👩‍👧".into())),
        });

        assert!(matches!(
            app.handle_key(press(KeyCode::Backspace)),
            Action::None
        ));
        assert!(matches!(
            app.session_dialog.as_ref().unwrap().rename.as_ref(),
            Some(super::SessionRename::Editing(input)) if input == "e\u{301} "
        ));
    }

    #[test]
    fn session_rename_clear_confirmation_ignores_enter_from_a_paste_burst() {
        let mut app = app();
        app.session_dialog = Some(super::SessionDialog {
            selected: 0,
            rename: Some(super::SessionRename::ConfirmClear),
        });
        app.last_key = Some(Instant::now());

        assert!(matches!(
            app.handle_key(press(KeyCode::Enter)),
            Action::None
        ));
        assert!(matches!(
            app.session_dialog.as_ref().unwrap().rename,
            Some(super::SessionRename::ConfirmClear)
        ));
    }

    #[test]
    fn session_rename_ignores_enter_from_an_unbracketed_paste_burst() {
        for input in [String::new(), "Pasted name".into()] {
            let mut app = app();
            app.session_dialog = Some(super::SessionDialog {
                selected: 0,
                rename: Some(super::SessionRename::Editing(input.clone())),
            });
            app.last_key = Some(Instant::now());

            assert!(matches!(
                app.handle_key(press(KeyCode::Enter)),
                Action::None
            ));
            assert!(matches!(
                app.session_dialog.as_ref().unwrap().rename.as_ref(),
                Some(super::SessionRename::Editing(actual)) if actual == &input
            ));
        }
    }

    #[test]
    fn pursue_requests_confirmation_even_when_already_enabled() {
        for (input, expected) in [
            (
                "/pursue",
                "Continue pursuing the existing theme of our conversation. Infer the goal from the conversation so far.",
            ),
            (
                "/pursue  first line\n  second line",
                "first line\n  second line",
            ),
            ("/pursue /persistent off", "/persistent off"),
        ] {
            for enabled in [false, true] {
                let mut app = app();
                app.execution_modes.insert("persistent", enabled);
                app.editor.insert_str(input);
                let Action::Submit {
                    prompt,
                    delivery: None,
                    pursue_draft: Some(draft),
                } = app.handle_key(press(KeyCode::Enter))
                else {
                    panic!("expected a pursuit for {input}");
                };
                assert_eq!(prompt.text, expected);
                assert_eq!(draft, input);
                assert_eq!(app.execution_modes["persistent"], enabled);
            }
        }
    }

    #[test]
    fn unavailable_or_busy_pursuit_keeps_the_draft() {
        for busy in [false, true] {
            let mut app = app();
            if busy {
                app.phase = Phase::Working;
                app.can_steer = true;
                app.can_queue = true;
                app.execution_modes.insert("persistent", true);
            }
            app.editor.insert_str("/pursue this goal");
            assert!(matches!(
                app.handle_key(press(KeyCode::Enter)),
                Action::None
            ));
            assert_eq!(app.editor.text(), "/pursue this goal");
        }
    }

    #[test]
    fn persistent_toggle_during_work_is_a_config_change_not_a_steer_or_cancel() {
        for (input, current) in [("/persistent off", true), ("/persistent", false)] {
            let mut app = app();
            app.phase = Phase::Working;
            app.execution_modes.insert("persistent", current);
            app.editor.insert_str(input);
            assert!(matches!(
                app.handle_key(press(KeyCode::Enter)),
                Action::SelectExecutionMode { id: "persistent", enabled } if enabled != current
            ));
            assert!(app.editor.is_empty());
            assert!(app.phase == Phase::Working);
            assert_eq!(app.execution_modes["persistent"], current);
        }
        let mut app = app();
        app.phase = Phase::Working;
        app.execution_modes.insert("ultra", true);
        app.editor.insert_str("/ultra off");
        assert!(matches!(
            app.handle_key(press(KeyCode::Enter)),
            Action::None
        ));
        assert_eq!(app.editor.text(), "/ultra off");
    }

    #[test]
    fn legacy_persistent_select_waits_for_idle() {
        let mut app = app();
        app.phase = Phase::Working;
        app.execution_modes.insert("persistent", true);
        app.select_modes.insert("persistent");
        app.editor.insert_str("/persistent off");
        assert!(matches!(
            app.handle_key(press(KeyCode::Enter)),
            Action::None
        ));
        assert_eq!(app.editor.text(), "/persistent off");
    }

    #[test]
    fn execution_mode_commands_use_only_advertised_state() {
        for (input, expected) in [
            ("/ultra", Some(("ultra", false))),
            ("/ultra on", Some(("ultra", true))),
            ("/persistent", Some(("persistent", true))),
            ("/persistent off ", Some(("persistent", false))),
            ("/persistent maybe", None),
        ] {
            let mut app = app();
            app.execution_modes = [("ultra", true), ("persistent", false)].into();
            app.editor.insert_str(input);
            let selection = match app.handle_key(press(KeyCode::Enter)) {
                Action::SelectExecutionMode { id, enabled } => Some((id, enabled)),
                Action::None => None,
                _ => panic!("unexpected action for {input}"),
            };
            assert_eq!(selection, expected);
            assert!(app.execution_modes["ultra"]);
            assert!(!app.execution_modes["persistent"]);
        }
        let mut app = app();
        app.editor.insert_str("/ultra");
        assert!(matches!(
            app.handle_key(press(KeyCode::Enter)),
            Action::None
        ));
    }

    #[test]
    fn effort_command_selects_directly_and_dialog_keys_toggle_and_select() {
        let mut app = app();
        app.set_effort(
            "medium".into(),
            ["default", "low", "medium", "high"]
                .into_iter()
                .map(|id| super::EffortChoice {
                    id: id.into(),
                    name: id.into(),
                })
                .collect(),
        );
        app.editor.insert_str("/effort high");
        let Action::SelectEffort {
            effort,
            save_defaults,
        } = app.handle_key(press(KeyCode::Enter))
        else {
            panic!("expected effort selection");
        };
        assert_eq!(effort, "high");
        assert!(!save_defaults);

        app.editor.insert_str("/effort");
        app.last_key = None;
        assert!(matches!(
            app.handle_key(press(KeyCode::Enter)),
            Action::None
        ));
        app.handle_key(press(KeyCode::Tab));
        app.handle_key(press(KeyCode::Down));
        let Action::SelectEffort {
            effort,
            save_defaults,
        } = app.handle_key(press(KeyCode::Enter))
        else {
            panic!("expected dialog effort selection");
        };
        assert_eq!(effort, "high");
        assert!(save_defaults);
    }

    #[test]
    fn model_search_ranks_the_full_query_and_only_keeps_meaningful_matches() {
        let mut app = app();
        app.set_model_choices(similar_models());
        app.model_dialog = Some(super::ModelDialog {
            query: "claude sonet".into(),
            selected: 0,
            save_defaults: false,
            provider: Some("anthropic".into()),
        });

        let ranked = app.selected_model_choices();
        assert_eq!(
            ranked
                .iter()
                .map(|choice| choice.model.as_str())
                .collect::<Vec<_>>(),
            ["claude-3-7-sonnet"]
        );

        app.model_dialog.as_mut().unwrap().query = "gpt".into();
        assert!(app.selected_model_choices().is_empty());

        app.model_dialog.as_mut().unwrap().query = "totally unrelated".into();
        assert!(app.selected_model_choices().is_empty());
    }

    #[test]
    fn model_dialog_navigates_from_providers_to_models_and_back() {
        let mut app = app();
        app.set_model_choices(similar_models());
        app.editor.insert_str("/model");
        assert!(matches!(
            app.handle_key(press(KeyCode::Enter)),
            Action::None
        ));
        // Opens on the provider page with the current provider selected.
        let dialog = app.model_dialog.as_ref().expect("model dialog");
        assert_eq!(dialog.provider, None);
        assert_eq!(dialog.selected, 0);
        assert_eq!(
            provider_names(&app),
            ["openai-subscription", "anthropic", "openrouter"]
        );
        assert!(app.selected_model_choices().is_empty());

        // Provider search matches provider names only.
        for character in "openr".chars() {
            app.handle_key(press(KeyCode::Char(character)));
        }
        assert_eq!(provider_names(&app), ["openrouter"]);
        app.handle_key(press(KeyCode::Enter));
        let dialog = app.model_dialog.as_ref().expect("model dialog");
        assert_eq!(dialog.provider.as_deref(), Some("openrouter"));
        assert_eq!(dialog.query, "");
        assert!(app.selected_model_providers().is_empty());
        assert_eq!(
            app.selected_model_choices()
                .iter()
                .map(|choice| choice.model.as_str())
                .collect::<Vec<_>>(),
            ["anthropic/claude-sonnet-4"]
        );

        // Esc returns to providers with a fresh search and the provider selected.
        app.handle_key(press(KeyCode::Char('x')));
        app.handle_key(press(KeyCode::Esc));
        let dialog = app.model_dialog.as_ref().expect("model dialog");
        assert_eq!(dialog.provider, None);
        assert_eq!(dialog.query, "");
        assert_eq!(dialog.selected, 2);

        // The current model is preselected within the current provider.
        app.model_dialog.as_mut().unwrap().selected = 0;
        app.handle_key(press(KeyCode::Enter));
        assert_eq!(app.model_dialog.as_ref().unwrap().selected, 2);
        let Action::SelectModel { choice, .. } = app.handle_key(press(KeyCode::Enter)) else {
            panic!("expected model selection");
        };
        assert_eq!(choice.model, "gpt-5.4");
        assert!(app.model_dialog.is_none());

        app.open_model_dialog();
        app.handle_key(press(KeyCode::Esc));
        assert!(app.model_dialog.is_none());
    }

    #[test]
    fn model_command_uses_multi_token_relevance_and_does_not_guess_on_no_match() {
        let mut app = app();
        app.set_model_choices(similar_models());
        app.editor.insert_str("/model claude 3 7 sonnet");

        let Action::SelectModel { choice, .. } = app.handle_key(press(KeyCode::Enter)) else {
            panic!("expected model selection");
        };
        assert_eq!(choice.model, "claude-3-7-sonnet");

        app.editor.insert_str("/model gpt mini");
        app.last_key = None;
        let Action::SelectModel { choice, .. } = app.handle_key(press(KeyCode::Enter)) else {
            panic!("expected model selection");
        };
        assert_eq!(choice.model, "gpt-4o-mini");

        app.editor.insert_str("/model completely unknown");
        app.last_key = None;
        assert!(matches!(
            app.handle_key(press(KeyCode::Enter)),
            Action::None
        ));
        assert_eq!(
            app.toast_text(),
            Some("no model matches \"completely unknown\"")
        );
    }

    #[test]
    fn notices_coalesce_without_overwriting_local_toasts_or_crossing_sessions() {
        let mut app = app();
        app.toast("local error");
        for text in ["old", "one", "two", "three", "one"] {
            app.apply(Update::Notice(text.into()));
        }
        assert_eq!(
            app.live_notices().collect::<Vec<_>>(),
            ["one", "three", "two"]
        );
        assert_eq!(app.toast_text(), Some("local error"));
        app.begin_session(super::SessionPresentation::Conversation);
        assert!(app.live_notices().next().is_none());
    }

    #[test]
    fn notices_expire_in_root_and_focused_child_when_idle() {
        let mut root = app();
        root.apply(Update::Runtime(agent_event(
            "child",
            "Scout",
            kit_core::events::SubagentStatus::Idle,
            Some(kit_core::events::GenerationOutcome::Success),
            1,
            None,
            (10, 20, Some(30)),
        )));
        root.focus_child("child".into());
        for child in [false, true] {
            let target = if child {
                &mut *root.child_views.get_mut("child").unwrap().app
            } else {
                &mut root
            };
            target.apply(Update::Notice("status".into()));
            target.notices[0].1 = Instant::now() - Duration::from_secs(5);
            assert!(root.needs_redraw_tick());
            assert!(root.tick());
            assert!(!root.needs_redraw_tick());
        }
    }

    #[test]
    fn maintenance_ticks_redraw_only_for_visible_changes() {
        let mut app = app();
        assert!(!app.tick());
        app.toast = Some(("done".into(), Instant::now()));
        assert!(app.needs_redraw_tick());
        assert!(
            !app.tick(),
            "a static toast should not redraw until it expires"
        );
        app.toast.as_mut().unwrap().1 = Instant::now() - Duration::from_secs(5);
        assert!(app.tick());
        assert!(app.toast.is_none());
        assert!(!app.tick());

        app.phase = Phase::Working;
        assert!(app.tick(), "working animations still advance");
        app.phase = Phase::Idle;
        assert!(!app.tick());
    }

    #[test]
    fn redraw_ticks_only_while_time_dependent_ui_is_visible() {
        let mut app = app();
        assert!(!app.needs_redraw_tick());

        app.phase = Phase::Working;
        assert!(app.needs_redraw_tick());
        app.phase = Phase::Idle;

        app.apply(Update::ToolStarted {
            id: "background".into(),
            title: "shell".into(),
            kind: ToolKind::Execute,
            script: None,
            backgrounded: true,
        });
        app.phase = Phase::Idle;
        assert!(app.needs_redraw_tick());
        assert!(app.tick(), "background tool animations still advance");

        app.apply(Update::ToolPatched {
            id: "background".into(),
            title: None,
            kind: None,
            status: Some(ToolCallStatus::Completed),
            script: None,
            output: None,
            images: None,
            append_output: false,
            intent: None,
            backgrounded: true,
        });
        assert!(!app.needs_redraw_tick());

        app.toast = Some(("done".into(), Instant::now() - Duration::from_secs(5)));
        assert!(app.needs_redraw_tick());
        app.tick();
        assert!(app.toast.is_none());
        assert!(!app.needs_redraw_tick());
    }

    #[test]
    fn exact_basename_and_contiguous_phrase_beat_broader_token_matches() {
        let mut app = app();
        app.set_model_choices(vec![
            model_choice("second", "gpt-4o-mini"),
            model_choice("second", "claude-sonnet-old"),
            model_choice("first", "family/claude-sonnet"),
            model_choice("second", "claude-new-sonnet"),
            model_choice("third", "other/claude-sonnet"),
            model_choice("first", "gpt-4o"),
        ]);

        assert_eq!(
            app.closest_model("claude-sonnet").unwrap().provider,
            "first"
        );
        assert_eq!(
            app.closest_model("claude sonnet").unwrap().provider,
            "first"
        );
        assert_eq!(app.closest_model("gpt 4o").unwrap().model, "gpt-4o");

        app.set_model_choices(vec![model_choice("first", "fooo-bar-foo")]);
        assert_eq!(app.closest_model("foo bar").unwrap().model, "fooo-bar-foo");
    }

    fn agent_event(
        id: &str,
        name: &str,
        status: kit_core::events::SubagentStatus,
        outcome: Option<kit_core::events::GenerationOutcome>,
        generation: u64,
        parent: Option<(&str, &str)>,
        timing: (u64, u64, Option<u64>),
    ) -> RuntimeEvent {
        let (created, started, finished) = timing;
        RuntimeEvent::SubagentStateChanged {
            id: id.into(),
            name: name.into(),
            status,
            outcome,
            generation,
            task: format!("task for {id}"),
            parent_id: parent.map(|(id, _)| id.into()),
            parent_name: parent.map(|(_, name)| name.into()),
            harness: "acp.kit".into(),
            vendor: kit_core::events::HarnessVendor::Kit,
            model: Some("test".into()),
            created_at_unix_ms: created,
            generation_started_at_unix_ms: started,
            generation_finished_at_unix_ms: finished,
        }
    }

    #[test]
    fn roster_excerpt_prioritizes_activity_and_resets_each_turn() {
        use kit_core::events::{SubagentActivity as Activity, SubagentStatus};
        let mut app = app();
        app.apply_runtime_at(
            agent_event(
                "scout",
                "Scout",
                SubagentStatus::Working,
                None,
                1,
                None,
                (1, 2, None),
            ),
            10,
        );
        let apply = |app: &mut App, activity| {
            app.apply_runtime_at(
                RuntimeEvent::SubagentActivity {
                    id: "scout".into(),
                    activity,
                },
                10,
            )
        };
        assert_eq!(app.agents["scout"].excerpt(), "task for scout");
        apply(
            &mut app,
            Activity::Title {
                title: Some("Session title".into()),
            },
        );
        assert_eq!(app.agents["scout"].excerpt(), "Session title");
        apply(
            &mut app,
            Activity::Plan {
                entry: Some("Implement parser".into()),
            },
        );
        assert_eq!(app.agents["scout"].excerpt(), "Implement parser");
        apply(
            &mut app,
            Activity::Tool {
                id: "a".into(),
                title: Some("Reading files".into()),
                running: Some(true),
            },
        );
        apply(
            &mut app,
            Activity::Tool {
                id: "b".into(),
                title: Some("Running tests".into()),
                running: Some(true),
            },
        );
        assert_eq!(app.agents["scout"].excerpt(), "Running tests");
        apply(
            &mut app,
            Activity::Tool {
                id: "b".into(),
                title: None,
                running: Some(false),
            },
        );
        // A late content-only or title update must not resurrect a completed tool.
        apply(
            &mut app,
            Activity::Tool {
                id: "b".into(),
                title: Some("Tests passed".into()),
                running: None,
            },
        );
        assert_eq!(app.agents["scout"].excerpt(), "Reading files");
        apply(
            &mut app,
            Activity::Tool {
                id: "a".into(),
                title: None,
                running: Some(false),
            },
        );
        assert_eq!(app.agents["scout"].excerpt(), "Implement parser");
        app.apply_runtime_at(
            agent_event(
                "scout",
                "Scout",
                SubagentStatus::Idle,
                None,
                1,
                None,
                (1, 2, Some(10)),
            ),
            10,
        );
        assert_eq!(app.agents["scout"].excerpt(), "Session title");
        apply(
            &mut app,
            Activity::Plan {
                entry: Some("Late plan".into()),
            },
        );
        assert_eq!(app.agents["scout"].excerpt(), "Session title");
        app.apply_runtime_at(
            agent_event(
                "scout",
                "Scout",
                SubagentStatus::Working,
                None,
                2,
                None,
                (1, 12, None),
            ),
            12,
        );
        apply(
            &mut app,
            Activity::Tool {
                id: "a".into(),
                title: Some("New turn".into()),
                running: Some(true),
            },
        );
        assert_eq!(app.agents["scout"].excerpt(), "New turn");
        app.apply_runtime_at(
            agent_event(
                "scout",
                "Scout",
                SubagentStatus::Working,
                None,
                3,
                None,
                (1, 14, None),
            ),
            14,
        );
        assert_eq!(app.agents["scout"].excerpt(), "Session title");
        apply(
            &mut app,
            Activity::Title {
                title: Some("  ".into()),
            },
        );
        assert_eq!(app.agents["scout"].excerpt(), "task for scout");
    }

    #[test]
    fn session_cost_reports_replace_totals_and_reset_with_session() {
        use agent_client_protocol::{schema::MaybeUndefined, v2::schema::Cost};
        let mut app = app();
        assert!(app.cost.is_none());
        for amount in [0.0, 1.25, 1.25, 2.0] {
            app.apply(Update::Usage {
                used: 1,
                size: 2,
                cost: MaybeUndefined::Value(Cost::new(amount, "USD")),
            });
            assert_eq!(app.cost.as_ref().unwrap().amount, amount);
        }
        for cost in [
            MaybeUndefined::Undefined,
            MaybeUndefined::Value(Cost::new(f64::NAN, "USD")),
            MaybeUndefined::Value(Cost::new(-1.0, "USD")),
            MaybeUndefined::Value(Cost::new(3.0, "bad")),
        ] {
            app.apply(Update::Usage {
                used: 2,
                size: 3,
                cost,
            });
            assert_eq!(app.cost.as_ref().unwrap().amount, 2.0);
        }
        app.start_session("replacement".into());
        assert!(app.cost.is_none());
    }

    #[test]
    fn subagent_cost_bridge_preserves_omission_and_clears_explicit_null() {
        use serde_json::json;
        let mut app = app();
        app.apply_runtime_at(
            agent_event(
                "child",
                "Child",
                kit_core::events::SubagentStatus::Working,
                None,
                1,
                None,
                (1, 2, None),
            ),
            10,
        );
        for (cost, expected) in [
            (Some(json!({"amount": 7.0, "currency": "USD"})), Some(7.0)),
            (None, Some(7.0)),
            (Some(serde_json::Value::Null), None),
        ] {
            let mut update = json!({"sessionUpdate":"usage_update","used":1,"size":100});
            if let Some(cost) = cost {
                update["cost"] = cost;
            }
            let usage = kit_core::acp_child::subagent_usage(&update).unwrap();
            let wire = serde_json::to_value(&usage).unwrap();
            let usage: kit_core::events::SubagentUsage = serde_json::from_value(wire).unwrap();
            app.apply_runtime_at(
                RuntimeEvent::SubagentUsage {
                    id: "child".into(),
                    used: usage.used,
                    size: usage.size,
                    cost: usage.cost,
                },
                11,
            );
            assert_eq!(
                app.agent_costs.get("child").map(|cost| cost.amount),
                expected
            );
            assert_eq!(
                app.agents["child"].cost.as_ref().map(|cost| cost.amount),
                expected
            );
            assert_eq!(app.subagent_cost_totals().get("USD").copied(), expected);
        }
    }

    #[test]
    fn subagent_cost_totals_include_nested_and_removed_sessions_by_currency() {
        use agent_client_protocol::v2::schema::Cost;
        use kit_core::events::SubagentStatus;
        let mut app = app();
        assert!(app.subagent_cost_totals().is_empty());
        for (id, parent) in [
            ("scout", None),
            ("nested", Some(("scout", "Scout"))),
            ("euro", None),
        ] {
            app.apply_runtime_at(
                agent_event(
                    id,
                    id,
                    SubagentStatus::Working,
                    None,
                    1,
                    parent,
                    (1, 2, None),
                ),
                10,
            );
        }
        for (id, amount, currency) in [
            ("scout", 1.0, "USD"),
            ("scout", 1.0, "USD"),
            ("scout", 1.5, "USD"),
            ("nested", 0.5, "USD"),
            ("euro", 0.0, "EUR"),
        ] {
            app.apply_runtime_at(
                RuntimeEvent::SubagentUsage {
                    id: id.into(),
                    used: 1,
                    size: 2,
                    cost: agent_client_protocol::schema::MaybeUndefined::Value(Cost::new(
                        amount, currency,
                    )),
                },
                11,
            );
        }
        app.apply_runtime_at(
            RuntimeEvent::SubagentUsage {
                id: "scout".into(),
                used: 2,
                size: 3,
                cost: agent_client_protocol::schema::MaybeUndefined::Undefined,
            },
            12,
        );
        app.apply_runtime_at(
            agent_event(
                "scout",
                "Scout",
                SubagentStatus::Idle,
                None,
                1,
                None,
                (1, 2, Some(12)),
            ),
            12,
        );
        assert_eq!(app.agents["scout"].cost.as_ref().unwrap().amount, 1.5);
        let totals = app.subagent_cost_totals();
        assert_eq!(totals["USD"], 2.0);
        assert_eq!(totals["EUR"], 0.0);
        app.apply_runtime_at(
            agent_event(
                "scout",
                "Scout",
                SubagentStatus::Removed,
                None,
                2,
                None,
                (1, 2, Some(14)),
            ),
            14,
        );
        assert!(!app.agents.contains_key("nested"));
        assert_eq!(app.subagent_cost_totals(), totals);
        app.start_session("replacement".into());
        assert!(app.subagent_cost_totals().is_empty());
    }

    #[test]
    fn subagent_usage_tracks_known_rows_and_survives_lifecycle_updates() {
        use kit_core::events::{HarnessVendor, SubagentStatus};
        let mut app = app();
        app.apply_runtime_at(
            RuntimeEvent::SubagentUsage {
                id: "scout".into(),
                used: 1,
                size: 2,
                cost: agent_client_protocol::schema::MaybeUndefined::Undefined,
            },
            10,
        );
        assert!(app.agents.is_empty(), "usage for an unknown row is dropped");
        app.apply_runtime_at(
            agent_event(
                "scout",
                "Scout",
                SubagentStatus::Working,
                None,
                1,
                None,
                (1, 2, None),
            ),
            10,
        );
        assert!(app.agents_all_kit());
        app.apply_runtime_at(
            RuntimeEvent::SubagentUsage {
                id: "scout".into(),
                used: 40_000,
                size: 200_000,
                cost: agent_client_protocol::schema::MaybeUndefined::Undefined,
            },
            11,
        );
        assert_eq!(
            app.agents["scout"].usage,
            Some(super::ContextUsage {
                used: 40_000,
                size: 200_000
            })
        );
        app.apply_runtime_at(
            agent_event(
                "scout",
                "Scout",
                SubagentStatus::Idle,
                Some(kit_core::events::GenerationOutcome::Success),
                1,
                None,
                (1, 2, Some(9)),
            ),
            12,
        );
        assert_eq!(
            app.agents["scout"].usage.map(|usage| usage.used),
            Some(40_000),
            "a lifecycle transition keeps the last reading"
        );

        let mut claude = agent_event(
            "designer",
            "Designer",
            SubagentStatus::Working,
            None,
            1,
            None,
            (1, 2, None),
        );
        if let RuntimeEvent::SubagentStateChanged {
            vendor, harness, ..
        } = &mut claude
        {
            *vendor = HarnessVendor::Claude;
            *harness = "acp.claude".into();
        }
        app.apply_runtime_at(claude, 13);
        assert!(!app.agents_all_kit());
        assert_eq!(app.agents["designer"].vendor, HarnessVendor::Claude);
    }

    #[test]
    fn agents_reduce_lifecycle_order_counts_and_duplicate_labels_by_id() {
        use kit_core::events::{GenerationOutcome, SubagentStatus};
        let mut app = app();
        app.apply_runtime_at(
            agent_event(
                "idle",
                "Scout",
                SubagentStatus::Idle,
                Some(GenerationOutcome::Success),
                1,
                None,
                (10, 20, Some(30)),
            ),
            100,
        );
        app.apply_runtime_at(
            agent_event(
                "working",
                "Scout",
                SubagentStatus::Working,
                None,
                2,
                Some(("idle", "Scout")),
                (11, 50, None),
            ),
            100,
        );
        app.apply_runtime_at(
            agent_event(
                "starting",
                "Pip",
                SubagentStatus::Starting,
                None,
                1,
                None,
                (9, 40, None),
            ),
            100,
        );

        assert_eq!(
            app.agents()
                .iter()
                .map(|row| row.id.as_str())
                .collect::<Vec<_>>(),
            vec!["starting", "idle", "working"]
        );
        assert_eq!(
            app.agents()
                .iter()
                .filter(|row| row.name == "Scout")
                .count(),
            2
        );
        assert_eq!(
            app.agent_counts(),
            super::AgentCounts {
                total: 3,
                starting: 1,
                working: 1,
                idle: 1
            }
        );

        app.apply_runtime_at(
            agent_event(
                "working",
                "Scout",
                SubagentStatus::Starting,
                None,
                1,
                None,
                (11, 20, None),
            ),
            100,
        );
        app.apply_runtime_at(
            agent_event(
                "working",
                "Scout",
                SubagentStatus::Idle,
                Some(GenerationOutcome::Success),
                2,
                Some(("idle", "Scout")),
                (11, 50, Some(90)),
            ),
            100,
        );
        assert_eq!(
            app.agents()
                .iter()
                .find(|row| row.id == "working")
                .unwrap()
                .status,
            SubagentStatus::Idle
        );
    }

    #[test]
    fn process_exit_retires_active_agents_without_overwriting_terminal_rows() {
        use kit_core::events::{GenerationOutcome, SubagentStatus};

        let mut app = app();
        for event in [
            agent_event(
                "starting",
                "Starting",
                SubagentStatus::Starting,
                None,
                1,
                None,
                (10, 20, None),
            ),
            agent_event(
                "working",
                "Working",
                SubagentStatus::Working,
                None,
                2,
                None,
                (11, 21, None),
            ),
            agent_event(
                "idle-failed",
                "Idle failed",
                SubagentStatus::Idle,
                Some(GenerationOutcome::Failed),
                1,
                None,
                (12, 22, Some(30)),
            ),
            agent_event(
                "removed-failed",
                "Removed failed",
                SubagentStatus::Removed,
                Some(GenerationOutcome::Failed),
                1,
                None,
                (13, 23, Some(90)),
            ),
        ] {
            app.apply_runtime_at(event, 100);
        }

        app.apply(Update::ProcessExited("runtime exited".into()));

        for id in ["starting", "working"] {
            let row = app
                .agents
                .get(id)
                .expect("active row remains as a tombstone");
            assert_eq!(row.status, SubagentStatus::Removed);
            assert_eq!(row.outcome, Some(GenerationOutcome::Failed));
            assert!(row.generation_finished_at_unix_ms.is_some());
        }
        let idle = app.agents.get("idle-failed").unwrap();
        assert_eq!(idle.status, SubagentStatus::Idle);
        assert_eq!(idle.generation_finished_at_unix_ms, Some(30));
        let removed = app.agents.get("removed-failed").unwrap();
        assert_eq!(removed.status, SubagentStatus::Removed);
        assert_eq!(removed.generation_finished_at_unix_ms, Some(90));
        assert_eq!(app.agent_counts().starting, 0);
        assert_eq!(app.agent_counts().working, 0);

        let retired_at = app.agents["working"]
            .generation_finished_at_unix_ms
            .unwrap();
        app.tick_at(retired_at + 4_000);
        assert_eq!(
            app.agents.keys().map(String::as_str).collect::<Vec<_>>(),
            vec!["idle-failed"]
        );
        assert!(!app.needs_redraw_tick());
    }

    #[test]
    fn expired_failed_removed_agent_keeps_ticker_enabled_until_cleanup() {
        use kit_core::events::{GenerationOutcome, SubagentStatus};

        let mut app = app();
        app.apply_runtime_at(
            agent_event(
                "failed",
                "Failed",
                SubagentStatus::Removed,
                Some(GenerationOutcome::Failed),
                1,
                None,
                (10, 20, Some(1_000)),
            ),
            1_000,
        );

        assert!(app.needs_redraw_tick());
        app.tick_at(5_000);
        assert!(!app.agents.contains_key("failed"));
        assert!(!app.needs_redraw_tick());
    }

    #[test]
    fn agents_render_roots_and_arbitrary_depth_in_tree_order() {
        use kit_core::events::SubagentStatus;
        let mut app = app();
        for event in [
            agent_event(
                "grand",
                "Grand",
                SubagentStatus::Idle,
                None,
                1,
                Some(("child", "Child")),
                (4, 4, Some(5)),
            ),
            agent_event(
                "root",
                "Root",
                SubagentStatus::Idle,
                None,
                1,
                None,
                (1, 1, Some(2)),
            ),
            agent_event(
                "great",
                "Great",
                SubagentStatus::Idle,
                None,
                1,
                Some(("grand", "Grand")),
                (5, 5, Some(6)),
            ),
            agent_event(
                "child",
                "Child",
                SubagentStatus::Idle,
                None,
                1,
                Some(("root", "Root")),
                (3, 3, Some(4)),
            ),
            agent_event(
                "other",
                "Other",
                SubagentStatus::Idle,
                None,
                1,
                None,
                (2, 2, Some(3)),
            ),
        ] {
            app.apply_runtime_at(event, 100);
        }

        assert_eq!(
            app.agents()
                .iter()
                .map(|row| row.id.as_str())
                .collect::<Vec<_>>(),
            vec!["root", "child", "grand", "great", "other"]
        );
        let tree = app.agent_tree_rows();
        assert_eq!(tree[0].ancestor_has_next_sibling, Vec::<bool>::new());
        assert!(tree[0].has_next_sibling);
        assert_eq!(tree[1].ancestor_has_next_sibling, vec![true]);
        assert_eq!(tree[2].ancestor_has_next_sibling, vec![true, false]);
        assert_eq!(tree[3].ancestor_has_next_sibling, vec![true, false, false]);
        assert!(!tree[4].has_next_sibling);
    }

    #[test]
    fn agents_sort_siblings_but_keep_active_descendants_with_idle_parents() {
        use kit_core::events::SubagentStatus;
        let mut app = app();
        for event in [
            agent_event(
                "idle-root",
                "Idle",
                SubagentStatus::Idle,
                None,
                1,
                None,
                (1, 1, Some(2)),
            ),
            agent_event(
                "late-child",
                "Late",
                SubagentStatus::Working,
                None,
                1,
                Some(("idle-root", "Idle")),
                (4, 4, None),
            ),
            agent_event(
                "early-child",
                "Early",
                SubagentStatus::Working,
                None,
                1,
                Some(("idle-root", "Idle")),
                (3, 3, None),
            ),
            agent_event(
                "starting-child",
                "Starting",
                SubagentStatus::Starting,
                None,
                1,
                Some(("idle-root", "Idle")),
                (5, 5, None),
            ),
            agent_event(
                "active-root",
                "Active",
                SubagentStatus::Working,
                None,
                1,
                None,
                (2, 2, None),
            ),
        ] {
            app.apply_runtime_at(event, 100);
        }

        assert_eq!(
            app.agents()
                .iter()
                .map(|row| row.id.as_str())
                .collect::<Vec<_>>(),
            vec![
                "active-root",
                "idle-root",
                "starting-child",
                "early-child",
                "late-child"
            ]
        );
    }

    #[test]
    fn agents_missing_parent_falls_back_to_root_then_reparents() {
        use kit_core::events::SubagentStatus;
        let mut app = app();
        app.apply_runtime_at(
            agent_event(
                "child",
                "Child",
                SubagentStatus::Working,
                None,
                1,
                Some(("parent", "Parent")),
                (2, 2, None),
            ),
            100,
        );
        app.apply_runtime_at(
            agent_event(
                "other",
                "Other",
                SubagentStatus::Idle,
                None,
                1,
                None,
                (3, 3, Some(4)),
            ),
            100,
        );
        assert_eq!(
            app.agents()
                .iter()
                .map(|row| row.id.as_str())
                .collect::<Vec<_>>(),
            vec!["child", "other"]
        );
        assert!(app.agent_tree_rows()[0].missing_parent);

        app.apply_runtime_at(
            agent_event(
                "parent",
                "Parent",
                SubagentStatus::Idle,
                None,
                1,
                None,
                (1, 1, Some(2)),
            ),
            100,
        );
        assert_eq!(
            app.agents()
                .iter()
                .map(|row| row.id.as_str())
                .collect::<Vec<_>>(),
            vec!["parent", "child", "other"]
        );
        assert!(!app.agent_tree_rows()[1].missing_parent);
    }

    #[test]
    fn malformed_agent_parent_cycles_render_every_row_once_as_roots() {
        use std::collections::HashSet;

        use kit_core::events::SubagentStatus;
        let mut app = app();
        for event in [
            agent_event(
                "a",
                "A",
                SubagentStatus::Idle,
                None,
                1,
                Some(("b", "B")),
                (1, 1, Some(2)),
            ),
            agent_event(
                "b",
                "B",
                SubagentStatus::Idle,
                None,
                1,
                Some(("a", "A")),
                (2, 2, Some(3)),
            ),
            agent_event(
                "child",
                "Child",
                SubagentStatus::Working,
                None,
                1,
                Some(("a", "A")),
                (3, 3, None),
            ),
            agent_event(
                "self",
                "Self",
                SubagentStatus::Idle,
                None,
                1,
                Some(("self", "Self")),
                (4, 4, Some(5)),
            ),
        ] {
            app.apply_runtime_at(event, 100);
        }

        let tree = app.agent_tree_rows();
        assert_eq!(tree.len(), 4);
        assert!(tree.iter().all(|row| row.depth == 0));
        let ids = tree
            .iter()
            .map(|row| row.row.id.as_str())
            .collect::<HashSet<_>>();
        assert_eq!(ids, HashSet::from(["a", "b", "child", "self"]));
    }

    #[test]
    fn agents_remove_strict_descendants_and_expire_failed_tombstones() {
        use kit_core::events::{GenerationOutcome, SubagentStatus};
        let mut app = app();
        app.apply_runtime_at(
            agent_event(
                "root",
                "Root",
                SubagentStatus::Idle,
                None,
                1,
                None,
                (1, 1, Some(2)),
            ),
            100,
        );
        app.apply_runtime_at(
            agent_event(
                "child",
                "Child",
                SubagentStatus::Idle,
                None,
                1,
                Some(("root", "Root")),
                (2, 2, Some(3)),
            ),
            100,
        );
        app.apply_runtime_at(
            agent_event(
                "grand",
                "Grand",
                SubagentStatus::Working,
                None,
                1,
                Some(("child", "Child")),
                (3, 3, None),
            ),
            100,
        );
        app.apply_runtime_at(
            agent_event(
                "root",
                "Root",
                SubagentStatus::Removed,
                None,
                1,
                None,
                (1, 1, Some(2)),
            ),
            100,
        );
        assert!(app.agents().is_empty());
        app.apply_runtime_at(
            agent_event(
                "child",
                "Child",
                SubagentStatus::Idle,
                None,
                1,
                Some(("root", "Root")),
                (2, 2, Some(3)),
            ),
            100,
        );
        assert!(app.agents().iter().all(|row| row.id != "child"));

        app.apply_runtime_at(
            agent_event(
                "failed",
                "Failed",
                SubagentStatus::Removed,
                Some(GenerationOutcome::Failed),
                1,
                None,
                (4, 10, Some(1_000)),
            ),
            1_000,
        );
        assert_eq!(app.agent_counts().total, 0);
        assert!(app.agents().iter().any(|row| row.id == "failed"));
        app.tick_at(4_999);
        assert!(app.agents().iter().any(|row| row.id == "failed"));
        app.tick_at(5_000);
        assert!(app.agents().iter().all(|row| row.id != "failed"));

        app.apply_runtime_at(
            agent_event(
                "closed",
                "Closed",
                SubagentStatus::Removed,
                Some(GenerationOutcome::Success),
                1,
                None,
                (5, 10, Some(20)),
            ),
            100,
        );
        assert!(app.agents().iter().all(|row| row.id != "closed"));
        app.apply_runtime_at(
            agent_event(
                "closed",
                "Closed",
                SubagentStatus::Working,
                None,
                1,
                None,
                (5, 10, None),
            ),
            100,
        );
        assert!(app.agents().iter().all(|row| row.id != "closed"));
    }

    #[test]
    fn removed_ancestor_fences_late_descendants_until_it_restarts() {
        use kit_core::events::SubagentStatus;
        let mut app = app();
        let child = |id: &'static str, parent: (&'static str, &'static str)| {
            agent_event(
                id,
                id,
                SubagentStatus::Working,
                None,
                1,
                Some(parent),
                (4, 4, None),
            )
        };
        app.apply_runtime_at(
            agent_event(
                "root",
                "Root",
                SubagentStatus::Idle,
                None,
                1,
                None,
                (1, 1, Some(2)),
            ),
            100,
        );
        app.apply_runtime_at(
            agent_event(
                "root",
                "Root",
                SubagentStatus::Removed,
                None,
                1,
                None,
                (1, 1, Some(2)),
            ),
            100,
        );
        app.apply_runtime_at(child("late-child", ("root", "Root")), 100);
        app.apply_runtime_at(child("late-grand", ("late-child", "late-child")), 100);
        assert!(app.agents().is_empty());

        app.apply_runtime_at(
            agent_event(
                "root",
                "Root",
                SubagentStatus::Working,
                None,
                2,
                None,
                (1, 3, None),
            ),
            100,
        );
        app.apply_runtime_at(child("late-child", ("root", "Root")), 100);
        app.apply_runtime_at(child("next-child", ("root", "Root")), 100);
        let ids = app
            .agents()
            .iter()
            .map(|row| row.id.as_str())
            .collect::<std::collections::HashSet<_>>();
        assert_eq!(ids, std::collections::HashSet::from(["root", "next-child"]));
    }

    #[test]
    fn agents_descendant_cleanup_terminally_suppresses_every_removed_depth() {
        use kit_core::events::SubagentStatus;
        let mut app = app();
        for event in [
            agent_event(
                "root",
                "Root",
                SubagentStatus::Idle,
                None,
                1,
                None,
                (1, 1, Some(2)),
            ),
            agent_event(
                "child",
                "Child",
                SubagentStatus::Starting,
                None,
                1,
                Some(("root", "Root")),
                (2, 2, None),
            ),
            agent_event(
                "grand",
                "Grand",
                SubagentStatus::Working,
                None,
                2,
                Some(("child", "Child")),
                (3, 3, None),
            ),
            agent_event(
                "great",
                "Great",
                SubagentStatus::Idle,
                None,
                3,
                Some(("grand", "Grand")),
                (4, 4, Some(5)),
            ),
        ] {
            app.apply_runtime_at(event, 100);
        }
        app.apply_runtime_at(
            agent_event(
                "root",
                "Root",
                SubagentStatus::Removed,
                None,
                1,
                None,
                (1, 1, Some(2)),
            ),
            100,
        );

        // Delayed events advance rank and/or generation at every removed depth.
        // Cleanup is terminal for immutable IDs, so none may recreate a row.
        for event in [
            agent_event(
                "child",
                "Child",
                SubagentStatus::Working,
                None,
                1,
                Some(("root", "Root")),
                (2, 2, None),
            ),
            agent_event(
                "grand",
                "Grand",
                SubagentStatus::Idle,
                None,
                2,
                Some(("child", "Child")),
                (3, 3, Some(90)),
            ),
            agent_event(
                "great",
                "Great",
                SubagentStatus::Working,
                None,
                4,
                Some(("grand", "Grand")),
                (4, 80, None),
            ),
        ] {
            app.apply_runtime_at(event, 100);
        }
        assert!(app.agents().is_empty());

        app.apply_runtime_at(
            agent_event(
                "unrelated",
                "Unrelated",
                SubagentStatus::Starting,
                None,
                1,
                None,
                (10, 10, None),
            ),
            100,
        );
        assert!(app.agents().iter().any(|row| row.id == "unrelated"));
    }

    #[test]
    fn agents_roster_auto_opens_once_per_session() {
        use kit_core::events::SubagentStatus;

        let mut app = app();
        app.editor.insert_str("draft");
        assert!(!app.show_agents());

        let launch = agent_event(
            "scout",
            "Scout",
            SubagentStatus::Starting,
            None,
            1,
            None,
            (10, 10, None),
        );
        app.apply_runtime_at(launch.clone(), 10);
        assert!(app.show_agents());
        assert_eq!(app.editor.text(), "draft");

        app.toggle_agents();
        app.apply_runtime_at(launch.clone(), 11);
        app.apply_runtime_at(
            agent_event(
                "second",
                "Second",
                SubagentStatus::Starting,
                None,
                1,
                None,
                (12, 12, None),
            ),
            12,
        );
        assert!(!app.show_agents());

        app.start_session("replacement".into());
        app.apply_runtime_at(launch, 13);
        assert!(app.show_agents());
    }

    #[test]
    fn agents_toggle_without_disturbing_editor() {
        let mut app = app();
        app.editor.insert_str("abc");
        app.handle_key(modified_press(KeyCode::Char('a'), KeyModifiers::CONTROL));
        app.handle_key(press(KeyCode::Char('X')));
        assert_eq!(app.editor.text(), "Xabc");

        assert!(!app.show_agents());
        assert!(matches!(
            app.handle_key(modified_press(KeyCode::Char('r'), KeyModifiers::CONTROL)),
            Action::None
        ));
        assert!(app.show_agents());

        app.editor.clear();
        app.editor.insert_str("/agents");
        app.last_key = None;
        assert!(matches!(
            app.handle_key(press(KeyCode::Enter)),
            Action::None
        ));
        assert!(!app.show_agents());
    }

    #[test]
    fn agents_mouse_scroll_is_independent_bounded_and_consumed() {
        use kit_core::events::SubagentStatus;
        use ratatui::layout::Rect;
        let mut app = app();
        for index in 0..5 {
            app.apply_runtime_at(
                agent_event(
                    &format!("s-{index}"),
                    "Agent",
                    SubagentStatus::Idle,
                    None,
                    1,
                    None,
                    (index, 1, Some(2)),
                ),
                100,
            );
        }
        app.set_agents_viewport(Rect::new(20, 5, 10, 4), 2);
        app.scroll = 7;
        let wheel = |kind, column, row| MouseEvent {
            kind,
            column,
            row,
            modifiers: KeyModifiers::NONE,
        };
        assert!(matches!(
            app.handle_mouse(wheel(MouseEventKind::ScrollDown, 20, 5)),
            Action::Redraw
        ));
        assert_eq!(app.agents_scroll(), 3);
        assert_eq!(app.scroll, 7);
        app.handle_mouse(wheel(MouseEventKind::ScrollUp, 29, 8));
        assert_eq!(app.agents_scroll(), 0);
        app.handle_mouse(wheel(MouseEventKind::ScrollDown, 30, 8));
        assert_eq!(app.agents_scroll(), 0);
    }

    mod canonical_group_tests {
        use super::super::*;

        fn app() -> App {
            App::new(
                PathBuf::from("/tmp"),
                "provider".into(),
                "model".into(),
                "a2a".into(),
            )
        }
        fn start(app: &mut App, id: &str, compose: bool, backgrounded: bool) {
            app.apply(Update::ToolStarted {
                id: id.into(),
                title: if compose { "compose" } else { "shell" }.into(),
                kind: ToolKind::default(),
                script: None,
                backgrounded,
            });
        }
        fn parent(app: &mut App, id: &str, owner: &str) {
            app.apply(Update::ToolParent {
                id: id.into(),
                parent: Some(owner.into()),
            });
        }
        fn patch(app: &mut App, id: &str, status: Option<ToolCallStatus>, text: &str) {
            app.apply(Update::ToolPatched {
                id: id.into(),
                title: None,
                kind: None,
                status,
                script: None,
                output: Some(vec![text.into()]),
                images: None,
                append_output: true,
                intent: None,
                backgrounded: false,
            });
        }
        fn call<'a>(app: &'a App, id: &str) -> &'a ToolCall {
            let Block::Tool(call) = &app.blocks[app.call_index(id).unwrap()] else {
                panic!("tool")
            };
            call
        }

        #[test]
        fn canonical_interleaving_orphans_cycles_and_sessions() {
            let mut app = app();
            start(&mut app, "arbitrary child", false, false);
            parent(&mut app, "arbitrary child", "root-b");
            assert!(app.tool_owners.is_empty());
            start(&mut app, "root-a", true, false);
            start(&mut app, "root-b", false, false);
            assert!(app.tool_owners.is_empty());
            app.apply(Update::ToolPatched {
                id: "root-b".into(),
                title: Some("compose".into()),
                kind: None,
                status: None,
                script: None,
                output: None,
                images: None,
                append_output: false,
                intent: None,
                backgrounded: false,
            });
            assert_eq!(app.tool_owners.get(&0), Some(&2));
            start(&mut app, "root-b/looks-related", false, false);
            parent(&mut app, "root-b/looks-related", "root-a");
            assert_eq!(app.grouped_tools[&1], vec![3]);
            assert_eq!(app.grouped_tools[&2], vec![0]);
            parent(&mut app, "root-b", "arbitrary child");
            assert!(!app.tool_owners.contains_key(&0));
            assert!(!app.tool_owners.contains_key(&2));
            parent(&mut app, "root-a", "root-a");
            assert!(app.tool_owners.is_empty());
            app.start_session("new".into());
            assert!(app.tool_indices.is_empty());
            assert!(app.grouped_tools.is_empty());
            start(&mut app, "arbitrary child", false, false);
            assert!(call(&app, "arbitrary child").parent_id.is_none());
        }

        #[test]
        fn canonical_terminal_parent_does_not_finish_child_and_patches_keep_identity() {
            let mut app = app();
            app.phase = Phase::Working;
            start(&mut app, "root", true, true);
            start(&mut app, "child", false, false);
            parent(&mut app, "child", "root");
            patch(
                &mut app,
                "root",
                Some(ToolCallStatus::Completed),
                "detached",
            );
            assert!(call(&app, "child").running());
            app.finish_turn_with_outcome(false, None);
            assert!(call(&app, "child").running());
            patch(&mut app, "child", Some(ToolCallStatus::Failed), "cancelled");
            patch(&mut app, "child", None, "late output");
            let child = call(&app, "child");
            assert_eq!(child.parent_id.as_deref(), Some("root"));
            assert_eq!(child.status, ToolCallStatus::Failed);
            assert_eq!(child.output, ["cancelled", "late output"]);
            assert!(!child.backgrounded);
            assert!(app.transcript_dirty.contains(&0));
        }

        #[test]
        fn finish_turn_only_terminalizes_active_foreground_calls() {
            for successful in [false, true] {
                let mut app = app();
                app.phase = Phase::Working;
                start(&mut app, "historical", false, false);
                patch(&mut app, "historical", Some(ToolCallStatus::Failed), "old");
                start(&mut app, "foreground", true, false);
                start(&mut app, "foreground-child", false, false);
                parent(&mut app, "foreground-child", "foreground");
                start(&mut app, "detached-completed", true, true);
                start(&mut app, "middle", true, false);
                parent(&mut app, "middle", "detached-completed");
                start(&mut app, "leaf", false, false);
                parent(&mut app, "leaf", "middle");
                patch(
                    &mut app,
                    "detached-completed",
                    Some(ToolCallStatus::Completed),
                    "done",
                );
                start(&mut app, "background-a", true, true);
                start(&mut app, "background-b", false, true);
                app.finish_turn_with_outcome(successful, None);
                let expected = if successful {
                    ToolCallStatus::Completed
                } else {
                    ToolCallStatus::Failed
                };
                for id in ["foreground", "foreground-child"] {
                    assert_eq!(call(&app, id).status, expected);
                    assert!(call(&app, id).finished.is_some());
                }
                assert_eq!(call(&app, "historical").status, ToolCallStatus::Failed);
                assert_eq!(
                    call(&app, "detached-completed").status,
                    ToolCallStatus::Completed
                );
                for id in ["middle", "leaf", "background-a", "background-b"] {
                    assert!(call(&app, id).running(), "{id}");
                }
                assert_eq!(
                    app.background_calls()
                        .iter()
                        .map(|call| call.id.as_str())
                        .collect::<Vec<_>>(),
                    ["background-a", "background-b"]
                );
                // Repeated idle terminal events cannot change inherited work.
                app.finish_turn_with_outcome(!successful, None);
                assert!(call(&app, "leaf").running());
            }
        }

        #[test]
        fn canonical_reparenting_updates_only_the_related_tree() {
            let mut app = app();
            start(&mut app, "leaf", false, false);
            parent(&mut app, "leaf", "middle");
            start(&mut app, "a", true, false);
            start(&mut app, "b", true, false);
            start(&mut app, "middle", false, false);
            parent(&mut app, "middle", "a");
            assert_eq!(app.grouped_tools[&1], vec![0, 3]);
            parent(&mut app, "middle", "b");
            assert!(!app.grouped_tools.contains_key(&1));
            assert_eq!(app.grouped_tools[&2], vec![0, 3]);
            parent(&mut app, "a", "b");
            parent(&mut app, "b", "a");
            assert!(app.tool_owners.is_empty());
            app.apply(Update::ToolParent {
                id: "a".into(),
                parent: None,
            });
            assert_eq!(app.grouped_tools[&1], vec![0, 2, 3]);
            parent(&mut app, "leaf", "missing");
            assert!(!app.tool_owners.contains_key(&0));
            assert_eq!(app.grouped_tools[&1], vec![2, 3]);
            start(&mut app, "missing", true, false);
            assert_eq!(app.grouped_tools[&4], vec![0]);
            assert_eq!(app.grouped_tools[&1], vec![2, 3]);
        }

        /// Opt-in benchmark at the real App update boundary. No timing assertions
        /// or production instrumentation: compare scaling across transcript sizes.
        #[test]
        #[ignore = "manual canonical ingestion benchmark; run with --ignored --nocapture"]
        fn canonical_ingestion_benchmark() {
            for count in [1_000, 2_000, 4_000, 8_000, 16_000] {
                let mut app = app();
                start(&mut app, "root", true, false);
                let started = Instant::now();
                for i in 0..count {
                    let id = format!("child-{i}");
                    app.apply(Update::ToolPatched {
                        id: id.clone(),
                        title: Some("shell".into()),
                        kind: None,
                        status: None,
                        script: None,
                        output: None,
                        images: None,
                        append_output: false,
                        intent: None,
                        backgrounded: false,
                    });
                    parent(&mut app, &id, "root");
                }
                let elapsed = started.elapsed();
                std::hint::black_box(&app);
                eprintln!(
                    "canonical ingestion: {count} calls, {elapsed:?}, {} ns/call",
                    elapsed.as_nanos() / count
                );
            }
        }

        #[test]
        fn canonical_automatic_focus_preserves_word_movement_and_separate_paging() {
            let mut app = app();
            app.paste("first second");
            start(&mut app, "root", true, false);
            for i in 0..70 {
                let id = format!("child {i}");
                start(&mut app, &id, false, false);
                parent(&mut app, &id, "root");
            }
            assert_eq!(app.focus_call().unwrap().id, "child 69");
            let page = call(&app, "root").child_page;
            assert!(page > 0);
            app.handle_key(KeyEvent::new(KeyCode::Left, KeyModifiers::ALT));
            assert_eq!(app.editor.cursor(), 6);
            assert_eq!(call(&app, "root").child_page, page);
            app.handle_key(KeyEvent::new(KeyCode::Right, KeyModifiers::ALT));
            assert_eq!(app.editor.cursor(), 12);
            assert_eq!(call(&app, "root").child_page, page);
            app.handle_key(KeyEvent::new(KeyCode::PageUp, KeyModifiers::ALT));
            assert_eq!(call(&app, "root").child_page, page - 1);
            assert_eq!(app.editor.cursor(), 12);
            app.handle_key(KeyEvent::new(KeyCode::PageDown, KeyModifiers::ALT));
            assert_eq!(call(&app, "root").child_page, page);
            assert_eq!(app.editor.cursor(), 12);
            assert_eq!(app.editor.text(), "first second");
        }

        #[test]
        fn canonical_nested_background_and_bounded_navigation() {
            let mut app = app();
            app.phase = Phase::Working;
            start(&mut app, "root", true, false);
            start(&mut app, "nested", true, true);
            parent(&mut app, "nested", "root");
            for i in 0..70 {
                let id = format!("child {i}");
                start(&mut app, &id, false, false);
                parent(&mut app, &id, "nested");
            }
            assert!(app.child_window(0).0.len() <= 32);
            app.finish_turn_with_outcome(false, None);
            assert!(call(&app, "child 69").running());
            app.focus_call_by_id("root".into());
            for _ in 0..3 {
                assert!(app.page_children(false));
            }
            let mut seen = Vec::new();
            for _ in 0..3 {
                seen.extend_from_slice(app.child_window(0).0);
                assert!(app.page_children(true));
            }
            assert_eq!(seen, app.grouped_tools[&0]);
            app.toggle_output("child 0");
            assert!(call(&app, "child 0").expanded);
            app.apply(Update::ToolParent {
                id: "child 0".into(),
                parent: None,
            });
            assert!(!app.tool_owners.contains_key(&2));
            assert!(call(&app, "child 0").expanded);
        }

        #[test]
        fn session_title_bounds_by_display_width_preserving_combining_marks() {
            let mut app = app();
            let prompt = format!("a{} next", "\u{0301}".repeat(130));
            app.blocks.push(Block::User(UserMessage {
                text: prompt,
                images: Vec::new(),
            }));
            assert!(
                app.session_title()
                    .is_some_and(|title| title.ends_with(" next"))
            );
        }

        #[test]
        fn tool_output_caps_retained_rows_while_preserving_observed_line_count() {
            let mut app = app();
            start(&mut app, "big", false, false);
            app.apply(Update::ToolPatched {
                id: "big".into(),
                title: None,
                kind: None,
                status: None,
                script: None,
                output: Some((0..1_000).map(|i| format!("line-{i}")).collect()),
                images: None,
                append_output: false,
                intent: None,
                backgrounded: false,
            });
            assert_eq!(call(&app, "big").output.len(), MAX_TOOL_OUTPUT_ROWS);
            assert_eq!(call(&app, "big").output[0], "line-0");
            assert_eq!(
                call(&app, "big").output[MAX_TOOL_OUTPUT_ROWS - 1],
                format!("line-{}", MAX_TOOL_OUTPUT_ROWS - 1)
            );
            assert_eq!(call(&app, "big").output_line_count(), 1_000);

            app.apply(Update::ToolPatched {
                id: "big".into(),
                title: None,
                kind: None,
                status: None,
                script: None,
                output: Some((0..4_500).map(|i| format!("more-{i}")).collect()),
                images: None,
                append_output: true,
                intent: None,
                backgrounded: false,
            });
            assert_eq!(call(&app, "big").output.len(), MAX_TOOL_OUTPUT_ROWS);
            assert_eq!(call(&app, "big").output_line_count(), MAX_TOOL_OUTPUT_LINES);

            app.apply(Update::ToolPatched {
                id: "big".into(),
                title: None,
                kind: None,
                status: None,
                script: None,
                output: Some(vec!["short".into()]),
                images: None,
                append_output: false,
                intent: None,
                backgrounded: false,
            });
            assert_eq!(call(&app, "big").output, ["short"]);
            assert_eq!(call(&app, "big").output_line_count(), 1);
        }

        #[test]
        fn edit_distance_within_matches_reference_and_model_tiers() {
            fn reference_edit(left: &str, right: &str) -> usize {
                let mut costs = (0..=right.chars().count()).collect::<Vec<_>>();
                for (row, a) in left.chars().enumerate() {
                    let mut previous = costs[0];
                    costs[0] = row + 1;
                    for (column, b) in right.chars().enumerate() {
                        let old = costs[column + 1];
                        costs[column + 1] = if a == b {
                            previous
                        } else {
                            1 + previous.min(costs[column]).min(old)
                        };
                        previous = old;
                    }
                }
                *costs.last().unwrap_or(&0)
            }

            let long_a = format!("{}alpha{}", "x".repeat(40), "y".repeat(40));
            let long_b = format!("{}alhpa{}", "x".repeat(40), "y".repeat(40));
            for (left, right) in [
                ("sonnet", "sonet"),
                ("claude", "claud"),
                ("gemini", "gemni"),
                ("café", "cafe"),
                ("gpt", "gpx"),
                (long_a.as_str(), long_b.as_str()),
            ] {
                let expected = reference_edit(left, right);
                let l_chars = left.chars().count();
                let r_chars = right.chars().count();
                for limit in 0..=2 {
                    assert_eq!(
                        super::super::edit_distance_within(left, l_chars, right, r_chars, limit),
                        (expected <= limit).then_some(expected),
                        "left={left} right={right} limit={limit}"
                    );
                }
            }

            let prepared = super::super::PreparedModelQuery::new("openrouter gemni flsh").unwrap();
            let mut scratch = super::super::ModelScoreScratch::default();
            let tier4 = prepared
                .score("google/gemini-2-5-flash", "openrouter", &mut scratch)
                .unwrap();
            assert_eq!(tier4.tier, 4);
            assert!(
                prepared
                    .score("google/gemini-2-5-flash", "", &mut scratch)
                    .is_none()
            );
        }
    }
}
