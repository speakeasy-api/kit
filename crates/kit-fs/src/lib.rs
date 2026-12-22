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
pub mod config_files;
#[path = "resilient_fs/mod.rs"]
mod filesystem;
#[doc(hidden)]
pub mod process_tree;
#[doc(hidden)]
pub mod storage_runtime;

pub use filesystem::*;
pub use storage_runtime::{
    finish_best_effort_recovery, finish_recovery, register_allocation_failure_cleanup,
    request_shutdown, shutdown_token, start_recovery_worker,
};

pub(crate) mod resilient_fs {
    pub use crate::filesystem::*;
}
