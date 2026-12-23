//! Subagent roster, compaction, and storage status shared by the runtime and
//! its ACP clients. Every value travels over ACP; nothing here is a transport.

use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

/// One status observation applied by a client after decoding its ACP carrier.
#[derive(Clone, Debug, PartialEq)]
pub enum RuntimeEvent {
    /// Process-wide durability state, independent of the active ACP session.
    StorageStatus { pending: bool, exhausted: bool },
    /// Automatic transcript compaction started.
    CompactionStarted,
    /// Automatic transcript compaction finished.
    CompactionFinished {
        reason: String,
        ok: bool,
        compacted: bool,
        millis: u64,
    },
    /// A direct subagent registry lifecycle transition was committed.
    SubagentStateChanged {
        id: String,
        name: String,
        status: SubagentStatus,
        outcome: Option<GenerationOutcome>,
        generation: u64,
        task: String,
        parent_id: Option<String>,
        parent_name: Option<String>,
        harness: String,
        vendor: HarnessVendor,
        model: Option<String>,
        created_at_unix_ms: u64,
        generation_started_at_unix_ms: u64,
        generation_finished_at_unix_ms: Option<u64>,
    },
    /// A subagent's ACP session reported its context window occupancy.
    SubagentUsage {
        id: String,
        used: u64,
        size: u64,
        cost:
            agent_client_protocol::schema::MaybeUndefined<agent_client_protocol::v2::schema::Cost>,
    },
    /// Steering support advertised by the child's negotiated ACP connection.
    SubagentCapabilities {
        id: String,
        generation: u64,
        can_steer: bool,
    },
    /// A child ACP update relevant to its roster excerpt.
    SubagentActivity {
        id: String,
        activity: SubagentActivity,
    },
}

/// Partial activity updates preserve omitted fields from earlier notifications.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SubagentActivity {
    Retry {
        progress: ProviderRetryProgress,
    },
    Tool {
        id: String,
        title: Option<String>,
        running: Option<bool>,
    },
    Plan {
        entry: Option<String>,
    },
    Title {
        title: Option<String>,
    },
}

/// ACP `_meta` key carrying [`SubagentRuntime`] on subagent announcements.
pub const SUBAGENT_RUNTIME_META: &str = "kit/subagent/runtime";
/// ACP `_meta` key carrying the latest [`SubagentActivity`] patch.
pub const SUBAGENT_ACTIVITY_META: &str = "kit/subagent/activity";
/// ACP `_meta` key carrying the latest [`SubagentUsage`] report.
pub const SUBAGENT_USAGE_META: &str = "kit/subagent/usage";
/// ACP `_meta` key carrying [`CompactionOutcome`] on a terminal compaction update.
pub const COMPACTION_META: &str = "kit/compaction";
/// Client and agent capability key for [`STORAGE_STATE_METHOD`] notifications.
pub const STORAGE_STATE_CAPABILITY: &str = "kit/storage/state";
pub const STORAGE_STATE_METHOD: &str = "_kit/storage/state";

/// Identity, lifecycle and timing a subagent announcement carries across ACP layers.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SubagentRuntime {
    pub harness: String,
    #[serde(default)]
    pub vendor: HarnessVendor,
    #[serde(default)]
    pub model: Option<String>,
    pub created_at_unix_ms: u64,
    pub generation_started_at_unix_ms: u64,
    #[serde(default)]
    pub generation_finished_at_unix_ms: Option<u64>,
    /// Absent from harnesses that predate lifecycle reporting over ACP.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifecycle: Option<SubagentLifecycle>,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SubagentLifecycle {
    pub status: SubagentStatus,
    #[serde(default)]
    pub outcome: Option<GenerationOutcome>,
    pub generation: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct SubagentUsage {
    pub used: u64,
    pub size: u64,
    #[serde(
        default,
        skip_serializing_if = "agent_client_protocol::schema::MaybeUndefined::is_undefined"
    )]
    pub cost:
        agent_client_protocol::schema::MaybeUndefined<agent_client_protocol::v2::schema::Cost>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct CompactionOutcome {
    pub reason: String,
    pub compacted: bool,
    pub millis: u64,
}

/// Sanitized observational accounting, not a second model/tool result.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ProviderRetryProgress {
    pub status: RetryStatus,
    pub route: agentkit_loop::ProviderRoute,
    /// Actual sends already started, not the planned next retry attempt.
    pub attempts: u64,
    pub category: Option<agentkit_loop::ProviderFailureReason>,
    pub next_delay_ms: u64,
    /// Requested durations of fully completed waits; interrupted waits add zero.
    pub completed_backoff_ms: u64,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RetryStatus {
    Scheduled,
    Succeeded,
    Stopped,
}

/// The product behind an ACP harness, inferred from its launch command.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum HarnessVendor {
    Kit,
    Claude,
    Codex,
    OpenCode,
    Copilot,
    Cursor,
    Pi,
    Antigravity,
    #[default]
    Unknown,
}

impl HarnessVendor {
    /// Classifies an argv-only launch line by its command basename and args.
    ///
    /// Tokens are matched whole so `copilot` never reads as `pi`, and
    /// `@agentclientprotocol/codex-acp@1.4.0` still yields `codex`.
    #[must_use]
    pub fn detect(command: &str, args: &[String]) -> Self {
        let basename = std::path::Path::new(command)
            .file_name()
            .map_or(command, |name| name.to_str().unwrap_or(command));
        let tokens = std::iter::once(basename)
            .chain(args.iter().map(String::as_str))
            .flat_map(|word| word.split(|c: char| !c.is_ascii_alphanumeric()))
            .filter(|token| !token.is_empty())
            .map(str::to_ascii_lowercase);
        for token in tokens {
            let vendor = match token.as_str() {
                "kit" => Self::Kit,
                "claude" => Self::Claude,
                "codex" => Self::Codex,
                "opencode" => Self::OpenCode,
                "copilot" => Self::Copilot,
                "cursor" => Self::Cursor,
                "pi" => Self::Pi,
                "antigravity" | "agy" => Self::Antigravity,
                _ => continue,
            };
            return vendor;
        }
        Self::Unknown
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SubagentStatus {
    Starting,
    Working,
    Idle,
    Removed,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum GenerationOutcome {
    Success,
    Failed,
}

/// Milliseconds since the Unix epoch, saturating at zero on a broken clock.
#[must_use]
pub fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or_default()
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
    use serde_json::json;

    use super::{
        GenerationOutcome, HarnessVendor, SubagentActivity, SubagentLifecycle, SubagentRuntime,
        SubagentStatus, SubagentUsage,
    };

    #[test]
    fn subagent_runtime_carries_lifecycle_with_stable_wire_names() {
        let runtime = SubagentRuntime {
            harness: "acp.kit".into(),
            vendor: HarnessVendor::Kit,
            model: Some("test-model".into()),
            created_at_unix_ms: 1_000,
            generation_started_at_unix_ms: 2_000,
            generation_finished_at_unix_ms: Some(3_000),
            lifecycle: Some(SubagentLifecycle {
                status: SubagentStatus::Idle,
                outcome: Some(GenerationOutcome::Success),
                generation: 2,
            }),
        };
        let wire = serde_json::to_value(&runtime).unwrap();
        assert_eq!(
            wire["lifecycle"],
            json!({"status": "idle", "outcome": "success", "generation": 2})
        );
        assert_eq!(wire["generationFinishedAtUnixMs"], 3_000);
        assert_eq!(
            serde_json::from_value::<SubagentRuntime>(wire).unwrap(),
            runtime
        );
    }

    #[test]
    fn subagent_runtime_without_lifecycle_or_vendor_still_reads() {
        let runtime: SubagentRuntime = serde_json::from_value(json!({
            "harness": "acp.kit",
            "createdAtUnixMs": 1,
            "generationStartedAtUnixMs": 2
        }))
        .unwrap();
        assert_eq!(runtime.vendor, HarnessVendor::Unknown);
        assert_eq!(runtime.lifecycle, None);
        assert!(
            serde_json::to_value(runtime)
                .unwrap()
                .get("lifecycle")
                .is_none()
        );
    }

    #[test]
    fn subagent_activity_round_trips() {
        for activity in [
            SubagentActivity::Tool {
                id: "tool".into(),
                title: None,
                running: Some(false),
            },
            SubagentActivity::Plan {
                entry: Some("Implement parser".into()),
            },
            SubagentActivity::Title { title: None },
        ] {
            let wire = serde_json::to_value(&activity).unwrap();
            assert_eq!(
                serde_json::from_value::<SubagentActivity>(wire).unwrap(),
                activity
            );
        }
    }

    #[test]
    fn subagent_usage_preserves_omitted_replaced_and_cleared_cost() {
        let omitted = json!({"used": 1, "size": 2});
        let usage: SubagentUsage = serde_json::from_value(omitted.clone()).unwrap();
        assert_eq!(serde_json::to_value(usage).unwrap(), omitted);
        let mut current = omitted;
        current["cost"] = json!({"amount": 1.25, "currency": "USD"});
        let usage: SubagentUsage = serde_json::from_value(current.clone()).unwrap();
        assert_eq!(serde_json::to_value(usage).unwrap(), current);
        let mut cleared = current.clone();
        cleared["cost"] = serde_json::Value::Null;
        let usage: SubagentUsage = serde_json::from_value(cleared.clone()).unwrap();
        assert_eq!(serde_json::to_value(usage).unwrap(), cleared);
        current["cost"]["amount"] = json!("invalid");
        assert!(serde_json::from_value::<SubagentUsage>(current).is_err());
    }

    #[test]
    fn vendor_detection_reads_whole_tokens_from_command_and_args() {
        let args = |list: &[&str]| {
            list.iter()
                .map(|arg| (*arg).to_string())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            HarnessVendor::detect(
                "npx",
                &args(&["-y", "@agentclientprotocol/claude-agent-acp@0.69.0"])
            ),
            HarnessVendor::Claude
        );
        assert_eq!(
            HarnessVendor::detect(
                "npx",
                &args(&["-y", "@agentclientprotocol/codex-acp@1.4.0"])
            ),
            HarnessVendor::Codex
        );
        assert_eq!(
            HarnessVendor::detect("cursor-agent", &args(&["acp"])),
            HarnessVendor::Cursor
        );
        assert_eq!(
            HarnessVendor::detect("/usr/local/bin/opencode", &args(&["acp"])),
            HarnessVendor::OpenCode
        );
        assert_eq!(
            HarnessVendor::detect("copilot", &args(&["--acp"])),
            HarnessVendor::Copilot
        );
        assert_eq!(
            HarnessVendor::detect("pi", &args(&["--mode", "acp"])),
            HarnessVendor::Pi
        );
        assert_eq!(
            HarnessVendor::detect("npx", &args(&["pi-acp"])),
            HarnessVendor::Pi
        );
        assert_eq!(
            HarnessVendor::detect("agy", &args(&["acp"])),
            HarnessVendor::Antigravity
        );
        assert_eq!(
            HarnessVendor::detect("antigravity", &[]),
            HarnessVendor::Antigravity
        );
        assert_eq!(
            HarnessVendor::detect("/opt/kit/bin/kit", &args(&["acp"])),
            HarnessVendor::Kit
        );
        assert_eq!(
            HarnessVendor::detect("python3", &args(&["mock-acp.py"])),
            HarnessVendor::Unknown
        );
        assert_eq!(
            HarnessVendor::detect("Copilot.exe", &[]),
            HarnessVendor::Copilot
        );
    }
}
