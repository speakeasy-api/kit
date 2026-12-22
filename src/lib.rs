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

pub use kit_core::*;
pub use kit_gateway as gateway;

#[cfg(feature = "tui")]
pub use kit_tui as tui;
