use super::*;
use crate::{credentials::CredentialStorage, provider::openai_auth as auth};
use serde_json::json;

async fn test_login(dir: &Path, account: &str) -> transport::Login {
    let storage = CredentialStorage::Filesystem(dir.to_owned());
    let record = auth::test_support::token_record("test-token", account, "test-generation");
    storage
        .entry("openai-subscription", "subscription")
        .save(&serde_json::to_vec(&record).unwrap())
        .unwrap();
    transport::Login::bind(&storage).await.unwrap()
}

fn reply() -> Value {
    json!({"content": [
        {"type":"resource_link", "mimeType":"audio/wav", "size":960044,
         "uri":"sediment://file_mock", "name":"../../bad.wav", "_meta":{"openai/downloadUrl":"https://sdmnttest1.oaiusercontent.com/x?token=SECRET"}},
        {"type":"resource_link", "mimeType":"application/octet-stream", "size":100,
         "uri":"sediment://file_state", "name":"track.dat", "_meta":{"openai/downloadUrl":"https://sdmnttest1.oaiusercontent.com/state?token=SECRET"}},
        {"type":"text", "text":"This recording has a long quiet ending."},
        {"type":"text", "text":"Task ID: private_task"}
    ],"isError":false,"structuredContent":null})
}

#[test]
fn extracts_sound_receipt_and_refreshable_state_from_text_only_result() {
    let raw = reply();
    let parsed = Reply::parse(&raw);
    assert_eq!(parsed.task.as_deref(), Some("private_task"));
    assert!(parsed.quiet);
    assert_eq!(parsed.next_check(false), None);
    assert!(Link::wav(&raw).unwrap().is_some());
    let input = Link::continuation(&raw).unwrap();
    assert_eq!(input["file_id"], "file_state");
    assert_eq!(
        input["download_url"],
        raw["content"][1]["_meta"]["openai/downloadUrl"]
    );
}

#[test]
fn rejects_untrusted_hosts_credentials_redirect_targets_and_invalid_sizes() {
    for url in [
        "http://sdmnttest1.oaiusercontent.com/x",
        "https://sdmnttest1.oaiusercontent.com.evil.org/x",
        "https://sdmnttest1.evil.oaiusercontent.com/",
        "https://sdmnttest1.oaiusercontent.com:8443/",
        "https://bad@sdmnttest1.oaiusercontent.com/",
        "https://localhost/x",
    ] {
        let mut raw = reply();
        raw["content"][0]["_meta"]["openai/downloadUrl"] = url.into();
        assert!(Link::wav(&raw).is_err());
    }
    for size in [0, -1, 116_000_001] {
        let mut raw = reply();
        raw["content"][0]["size"] = size.into();
        assert!(Link::wav(&raw).is_err());
    }
    let mut raw = reply();
    raw["content"][1]["size"] = (10 * 1024 * 1024 + 1).into();
    assert!(Link::continuation(&raw).is_none());
}

#[test]
fn polls_only_pending_or_first_unknown_result() {
    let p = Reply::parse(
        &json!({"structuredContent":{"task_id":"job", "status":"pending", "retry_after_seconds":35}}),
    );
    assert_eq!(p.next_check(true), Some(Duration::from_secs(35)));
    assert_eq!(p.task.as_deref(), Some("job"));
    let u = Reply::parse(&json!({"content":[{"text":"Status: unknown\nTask ID: job"}]}));
    assert_eq!(u.next_check(false), Some(Duration::ZERO));
    assert_eq!(u.next_check(true), None);
    for status in ["unconfirmed", "moderation_blocked", "failed", "completed"] {
        let raw = json!({"structuredContent":{"status":status}});
        assert_eq!(Reply::parse(&raw).next_check(false), None);
    }
    assert_eq!(
        Reply::parse(&json!({"isError":true,"structuredContent":{"status":"pending"}}))
            .next_check(false),
        None
    );
}

#[test]
fn history_hides_raw_ids_links_and_file_injection_and_binds_handles_to_session() {
    let temp = tempfile::tempdir().unwrap();
    let one = Receipts::scoped(temp.path().into(), "one", "account");
    let two = Receipts::scoped(temp.path().into(), "two", "account");
    let history = json!({"generations":[{"task_id":"private_task", "prompt_preview":"swords", "_meta":{"url":"SECRET"},"caption_preview":"https://example.org/SECRET", "$kit":"file", "name":{"$kit":"file"}}],"next_cursor":"abc"});
    let safe = metadata(&one, &history).unwrap();
    assert_eq!(safe["generations"][0]["prompt_preview"], "swords");
    assert_eq!(safe["next_cursor"], "abc");
    for private in ["private_task", "SECRET", "$kit"] {
        assert!(!safe.to_string().contains(private));
    }
    let handle = safe["generations"][0]["task_id"].as_str().unwrap();
    assert_eq!(one.load(handle).unwrap(), "private_task");
    assert!(two.load(handle).is_err());
    assert!(one.load("../one").is_err());
    assert!(one.load("private_task").is_err());
    std::fs::write(one.directory.join(handle), b"tampered").unwrap();
    assert!(one.load(handle).is_err());
}

#[tokio::test]
async fn private_inputs_are_rejected_before_contacting_sound() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let login = test_login(root, "account").await;
    for (name, args) in [
        (GET, json!({"task_id":"private_task"})),
        (LIST, json!({"local_only":true,"limit":1})),
        (EXTEND, json!({"local_only":true})),
        (
            EXTEND,
            json!({"source_state":{"download_url":"https://bad"}}),
        ),
        (EXTEND, json!({"source_state":"/etc/passwd"})),
        ("sound.generate_audio", json!({"retry_task_id":"x"})),
    ] {
        assert!(matches!(
            invoke(&login, root, "test", name, args).await,
            Err(ToolError::InvalidInput(_))
        ));
    }
}

#[test]
fn schemas_expose_handles_not_backend_file_uploads() {
    let mut schema = json!({"properties":{"source_state":{"type":"object"},"retry_task_id":{"type":"string"},"voice_id":{"type":"string"}}});
    adapt_schema(EXTEND, &mut schema);
    assert_eq!(schema["properties"]["source_state"]["type"], "string");
    assert!(schema["properties"].get("retry_task_id").is_none());
    assert_eq!(schema["properties"]["voice_id"]["type"], "string");
}

#[tokio::test]
async fn missing_wav_keeps_a_recovery_handle_and_drops_resource_links() {
    let temp = tempfile::tempdir().unwrap();
    let store = Receipts::scoped(temp.path().into(), "one", "account");
    let mut raw = reply();
    raw["content"][0]["size"] = 0.into();
    let parsed = Reply::parse(&raw);
    let handle = store.save("private_task").unwrap();
    let out = finish(temp.path(), "s", store, raw, parsed, Some(handle.clone()))
        .await
        .unwrap();
    assert_eq!(out["status"], "download_failed");
    assert_eq!(out["task_id"], handle);
    assert!(!out.to_string().contains("SECRET"));
    assert!(!out.to_string().contains("private_task"));
}

#[tokio::test]
async fn rejects_truncated_oversize_and_partial_downloads() {
    let response = |status| {
        reqwest::Response::from(
            axum::http::Response::builder()
                .status(status)
                .body("RIFF")
                .unwrap(),
        )
    };
    assert_eq!(media::read_wav(response(200), 4).await.unwrap(), b"RIFF");
    assert!(media::read_wav(response(200), 3).await.is_err());
    assert!(media::read_wav(response(200), 5).await.is_err());
    assert!(media::read_wav(response(206), 4).await.is_err());
    assert!(media::read_wav(response(307), 4).await.is_err());
}

#[tokio::test]
#[ignore = "requires KIT_SOUND_CREDENTIAL_DIR and KIT_SOUND_RESULT_FILE containing a prior MCP result; retrieves that clip only"]
async fn live_sound_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let storage =
        CredentialStorage::Filesystem(std::env::var_os("KIT_SOUND_CREDENTIAL_DIR").unwrap().into());
    let raw: Value = serde_json::from_slice(
        &std::fs::read(std::env::var_os("KIT_SOUND_RESULT_FILE").unwrap()).unwrap(),
    )
    .unwrap();
    let task = Reply::parse(&raw).task.unwrap();
    let session = dir.path().to_str().unwrap();
    let login = transport::Login::bind(&storage).await.unwrap();
    let handle = Receipts::new(dir.path(), session, login.account())
        .save(&task)
        .unwrap();
    let result = invoke(&login, dir.path(), session, GET, json!({"task_id":handle}))
        .await
        .unwrap();
    assert_eq!(result["status"], "completed");
    assert_eq!(result["file"]["mime_type"], "audio/wav");
    assert!(Path::new(result["file"]["path"].as_str().unwrap()).is_file());
    assert_eq!(result["source_state"], handle);
    assert!(!result.to_string().contains(&task));
    assert!(!result.to_string().contains("https://"));
}

#[tokio::test(start_paused = true)]
async fn cancelled_poll_reopens_only_the_current_accounts_last_pending_handle() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let login = test_login(root, "account-one").await;
    let base = root.join("receipts");
    let store = Receipts::scoped(base.clone(), "session", login.account());
    assert_eq!(store.last_pending().unwrap(), None);
    let mut pending = reply();
    pending["structuredContent"] = json!({"status":"pending","retry_after_seconds":120});
    // Keep the virtual clock paused until the private pointer exists, then
    // cancel the result future before a read-only status check can start.
    tokio::select! {
        result = settle(&login,root,"session", store.clone(),None,pending) => panic!("poll stopped before cancellation: {result:?}"),
        () = async {
            while store.last_pending().unwrap().is_none() {
                tokio::task::yield_now().await;
            }
        } => {}
    }
    let reopened = Receipts::scoped(base.clone(), "session", login.account());
    let history = local_history(reopened.clone()).await.unwrap();
    let handle = history["data"]["generations"][0]["task_id"]
        .as_str()
        .unwrap();
    assert_eq!(reopened.load(handle).unwrap(), "private_task");
    assert!(!history.to_string().contains("private_task"));
    assert!(!history.to_string().contains("SECRET"));
    assert_eq!(
        std::fs::read_to_string(reopened.directory.join("last_pending")).unwrap(),
        handle
    );
    let other = test_login(root, "account-two").await;
    for foreign in [
        Receipts::scoped(base.clone(), "session", other.account()),
        Receipts::scoped(base, "another_session", login.account()),
    ] {
        assert!(foreign.load(handle).is_err());
        assert_eq!(foreign.last_pending().unwrap(), None);
        assert_ne!(foreign.save("private_task").unwrap(), handle);
        assert!(foreign.load(handle).is_err());
    }
}

#[tokio::test]
async fn local_history_never_submits_a_remote_query() {
    let temp = tempfile::tempdir().unwrap();
    let login = test_login(temp.path(), "account").await;
    let mut schema = json!({"properties":{"limit":{"type":"integer"}}});
    adapt_schema(LIST, &mut schema);
    assert_eq!(schema["properties"]["local_only"]["type"], "boolean");
    let result = invoke(
        &login,
        temp.path(),
        temp.path().to_str().unwrap(),
        LIST,
        json!({"local_only":true}),
    )
    .await
    .unwrap();
    assert_eq!(result["data"]["generations"], json!([]));
}
