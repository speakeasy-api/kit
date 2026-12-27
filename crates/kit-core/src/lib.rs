// Production policy is deliberately non-overridable. Test-only scopes below
// retain assertions and unwrap ergonomics; placeholder lints remain denied.
#![cfg_attr(
    not(test),
    forbid(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::unreachable,
        clippy::todo,
        clippy::unimplemented,
        clippy::disallowed_methods,
        clippy::disallowed_macros
    )
)]

#[doc(hidden)]
pub mod acp_child;
pub mod ahp;
mod artifacts;
pub mod compaction;
#[doc(hidden)]
pub mod compose_output;
pub mod config_editor;
#[doc(hidden)]
pub use kit_fs::config_files;
#[doc(hidden)]
pub mod credentials;
mod diagnostic_transport;
mod discovery;
pub mod docs;
pub mod events;
mod fatal;
pub use fatal::flush_retry_log;
#[doc(hidden)]
pub mod file_search;
pub mod gateway;
mod http_client;
mod managed_files;
mod modes;
mod oauth;
pub(crate) use kit_fs::process_tree;
pub use kit_plugins as plugins;
pub mod protocols;
pub mod provider;
pub mod request_budget;
pub mod runtime;
mod workload_auth;
/// Shared internal filesystem and process-lifetime recovery controls.
pub use kit_fs as resilient_fs;
pub(crate) use kit_fs::storage_runtime;
pub mod session;
pub mod telemetry;
pub mod tools;
pub mod transcript;

#[cfg(test)]
pub(crate) const REPO_ROOT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../..");

pub use acp_child::{
    AcpHarnessProfile, AcpHarnesses, AcpPermissionPolicy, BUILTIN_HARNESS, SubagentHarnessPolicy,
};
pub use modes::{ExecutionModeOverrides, ExecutionModes};
pub use provider::{ProviderKind, ReasoningEffort};
pub use runtime::Runtime;
