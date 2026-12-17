#![allow(
    clippy::unwrap_used,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]

use super::catalog_tests::{adapter, request, respond};
use super::*;

#[tokio::test]
async fn native_catalog_recovers_a_refused_token_during_effort_admission() {
    let (mut adapter, listener, _directory) = adapter().await;
    adapter.reasoning_effort = ReasoningEffort::from_id("xhigh").unwrap();
    let entry = adapter
        .config
        .credential_storage
        .entry("openai-subscription", "subscription");
    let (session, ()) = tokio::join!(adapter.start_session(SessionConfig::new("native")), async {
        let first = request(&listener).await;
        // Another process has already rotated the token under the same login.
        let fresh = auth::test_support::token_record("fresh", "account", "generation");
        entry.save(&serde_json::to_vec(&fresh).unwrap()).unwrap();
        respond(first, "401 Unauthorized", "").await;
        respond(
            request(&listener).await,
            "200 OK",
            r#"{"models":[{"slug":"gpt-5.4","supported_reasoning_levels":[{"effort":"xhigh"}]}]}"#,
        )
        .await;
    });
    session.unwrap();
}

#[tokio::test]
async fn native_catalog_rejects_a_new_login_during_refresh() {
    let (adapter, listener, _directory) = adapter().await;
    let (lookup, ()) = tokio::join!(adapter.model_catalog(), async {
        let first = request(&listener).await;
        let replacement = auth::test_support::token_record("replacement", "account", "new-login");
        adapter
            .config
            .credential_storage
            .entry("openai-subscription", "subscription")
            .save(&serde_json::to_vec(&replacement).unwrap())
            .unwrap();
        respond(first, "403 Forbidden", "").await;
    });
    assert!(matches!(lookup, Err(error) if error.to_string().contains("credentials changed")));
}
