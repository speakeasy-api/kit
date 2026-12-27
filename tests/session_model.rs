#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]

use std::{
    path::Path,
    process::Stdio,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[derive(Default)]
struct Provider {
    listed: Mutex<Vec<&'static str>>,
    completions: Mutex<Vec<String>>,
    messages: Mutex<Vec<serde_json::Value>>,
    await_title_request: bool,
    title_received: tokio::sync::Notify,
}

async fn serve(listener: tokio::net::TcpListener, provider: Arc<Provider>) {
    'connections: loop {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        let mut buffer = [0; 4096];
        let body = loop {
            let n = stream.read(&mut buffer).await.unwrap();
            // A short prompt can finish and cancel a title request after TCP
            // connect but before HTTP dispatch. Keep serving resumed prompts.
            if n == 0 && request.is_empty() {
                continue 'connections;
            }
            assert!(n > 0, "incomplete HTTP request");
            request.extend_from_slice(&buffer[..n]);
            let Some(end) = request.windows(4).position(|s| s == b"\r\n\r\n") else {
                continue;
            };
            let headers = String::from_utf8_lossy(&request[..end]).to_string();
            let length: usize = headers
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse().unwrap())
                })
                .unwrap_or(0);
            if request.len() >= end + 4 + length {
                break request[end + 4..end + 4 + length].to_vec();
            }
        };
        let mut foreground = false;
        let response = if request.starts_with(b"GET") {
            let models: Vec<_> = provider
                .listed
                .lock()
                .unwrap()
                .iter()
                .map(|id| serde_json::json!({"id": id}))
                .collect();
            let body = serde_json::json!({"data": models}).to_string();
            format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
        } else {
            let request: serde_json::Value = serde_json::from_slice(&body).unwrap();
            provider
                .messages
                .lock()
                .unwrap()
                .push(request["messages"].clone());
            foreground = request["model"] != "google/gemini-3.5-flash-lite";
            provider
                .completions
                .lock()
                .unwrap()
                .push(request["model"].as_str().unwrap().to_owned());
            let body = "data: {\"id\":\"test\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"hello\"},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":2,\"total_tokens\":12}}\n\ndata: [DONE]\n\n";
            format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
        };
        if foreground && provider.await_title_request {
            // Ensure the title request is in flight before returning the answer.
            let provider = Arc::clone(&provider);
            tokio::spawn(async move {
                provider.title_received.notified().await;
                stream.write_all(response.as_bytes()).await.unwrap();
            });
        } else if foreground || request.starts_with(b"GET") {
            stream.write_all(response.as_bytes()).await.unwrap();
        } else {
            // Never complete the title. The command must be able to finish first.
            provider.title_received.notify_one();
            tokio::spawn(async move {
                let _ = stream.read(&mut [0; 1]).await;
            });
        }
    }
}

async fn run_prompt(home: &Path, url: &str, args: &[&str]) -> std::process::Output {
    let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_kit"));
    command
        .env_clear()
        .env("HOME", home)
        .env("PATH", "/usr/bin:/bin")
        .env("OPENROUTER_API_KEY", "local-test-key")
        .env("OPENROUTER_BASE_URL", url)
        .args(["prompt", "--credential-store", "memory", "--root"])
        .arg(home)
        .args(args)
        .arg("hello")
        .stdin(Stdio::null())
        .kill_on_drop(true);
    tokio::time::timeout(Duration::from_secs(30), command.output())
        .await
        .expect("local prompt must settle")
        .unwrap()
}

async fn prompt(home: &Path, url: &str, args: &[&str]) {
    let output = run_prompt(home, url, args).await;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn transcript(home: &Path) -> std::path::PathBuf {
    let paths: Vec<_> = std::fs::read_dir(home.join(".kit/sessions"))
        .unwrap()
        .flat_map(|workspace| std::fs::read_dir(workspace.unwrap().path()).unwrap())
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "jsonl"))
        .collect();
    assert_eq!(paths.len(), 1);
    paths.into_iter().next().unwrap()
}

fn latest_usage_model(path: &Path) -> serde_json::Value {
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .rev()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .find(|record| !record["item"]["usage"].is_null())
        .expect("transcript should record usage")["item"]["usage"]["metadata"]["kit.model"]
        .clone()
}

async fn title_fixture(
    settings: &str,
    await_title_request: bool,
) -> (
    tempfile::TempDir,
    String,
    Arc<Provider>,
    tokio::task::JoinHandle<()>,
) {
    let home = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(home.path().join(".kit")).unwrap();
    std::fs::write(
        home.path().join(".kit/config.toml"),
        format!("provider = 'openrouter'\nmodel = 'test/default'\n{settings}"),
    )
    .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!(
        "http://{}/api/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    let provider = Arc::new(Provider {
        await_title_request,
        ..Default::default()
    });
    *provider.listed.lock().unwrap() = vec!["test/default", "google/gemini-3.5-flash-lite"];
    let server = tokio::spawn(serve(listener, Arc::clone(&provider)));
    (home, url, provider, server)
}

#[tokio::test]
async fn disabled_titles_skip_inference_even_with_an_eligible_model() {
    let (home, url, provider, server) = title_fixture(
        "[titles]\nenabled = false\ncross_provider_fallback = true\n",
        false,
    )
    .await;
    prompt(home.path(), &url, &[]).await;
    server.abort();
    assert_eq!(*provider.completions.lock().unwrap(), ["test/default"]);
    assert_eq!(
        latest_usage_model(&transcript(home.path())),
        "openrouter:test/default"
    );
}

#[tokio::test]
async fn one_shot_finishes_with_an_unanswered_title_request() {
    let (home, url, provider, server) = title_fixture("", true).await;
    prompt(home.path(), &url, &[]).await;
    server.abort();
    assert_eq!(provider.completions.lock().unwrap().len(), 2);
    let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_kit"))
        .env_clear()
        .env("HOME", home.path())
        .args(["sessions", "--root"])
        .arg(home.path())
        .output()
        .await
        .unwrap();
    let listing = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && listing.contains("hello"),
        "{listing}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[cfg(unix)]
#[tokio::test]
async fn titles_use_only_the_admitted_prompt() {
    use serde_json::json;
    for (event, target, deny) in [
        ("turn.start", "prompt", true),
        ("turn.start", "prompt", false),
        ("model.request.before", "request", true),
        ("model.request.before", "request", false),
    ] {
        let (home, url, provider, server) = title_fixture("", !deny).await;
        let agents = home.path().join(".agents");
        std::fs::create_dir_all(&agents).unwrap();
        let effect = if deny {
            json!({"type":"deny", "reason":"blocked"})
        } else {
            json!({"type":"modify","target":target,"operation":"replace","value":[{"id":"edited","role":"user","parts":[{"id":"edited/0","kind":"text","mediaType":"text/plain","selection":"body","text":"redacted"}]}]})
        };
        let mut effects = vec![effect];
        if !deny && event == "model.request.before" {
            effects.push(json!({
                "type":"inject", "target":"context", "operation":"append", "deliverAt":"now",
                "value":[{"id":"extra", "role":"user", "parts":[{
                    "id":"extra/0", "kind":"text", "mediaType":"text/plain",
                    "selection":"body", "text":"private context"
                }]}]
            }));
        }
        let script = r#"import json,sys
req=json.loads(sys.stdin.readline())
print(json.dumps({'jsonrpc':'2.0','id':req['id'],'result':{'protocolVersion':'draft','effects':json.loads(sys.argv[1])}}))"#;
        let hooks = json!({"protocolVersion":"draft","hooks":[{"id":"dev.kit.policy",
            "transport":{"type":"stdio","command":"python3","args":["-c",script,serde_json::to_string(&effects).unwrap()],"lifecycle":"per_event"},
            "subscriptions":[{"events":[event],"mode":"intercept","timeoutMs":5000,"failurePolicy":"fail-closed","content":{"default":"body"}}]}]});
        std::fs::write(agents.join("hooks.json"), hooks.to_string()).unwrap();
        let output = run_prompt(home.path(), &url, &[]).await;
        server.abort();
        let messages = provider.messages.lock().unwrap();
        assert_eq!(
            output.status.success(),
            !deny,
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        if deny {
            assert!(messages.is_empty());
        } else {
            assert_eq!(messages.len(), 2);
            let models = provider.completions.lock().unwrap();
            let request = |model: &str| {
                let index = models.iter().position(|name| name == model).unwrap();
                messages[index].to_string()
            };
            let foreground = request("test/default");
            assert!(foreground.contains("redacted"));
            assert!(!foreground.contains("\"hello\""));
            if event == "model.request.before" {
                assert!(foreground.contains("private context"));
            }
            let title = request("google/gemini-3.5-flash-lite");
            assert!(!title.contains("private context"));
            assert!(title.contains("redacted"));
            assert!(!title.contains("\"hello\""));
        }
    }
}

#[tokio::test]
async fn resumed_prompt_restores_overrides_and_falls_back_from_the_recorded_model() {
    let home = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(home.path().join(".kit")).unwrap();
    std::fs::write(
        home.path().join(".kit/config.toml"),
        "provider = \"openrouter\"\nmodel = \"test/default\"\n[titles]\nenabled = false\n",
    )
    .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!(
        "http://{}/api/v1/chat/completions",
        listener.local_addr().unwrap()
    );
    let provider = Arc::new(Provider::default());
    *provider.listed.lock().unwrap() = vec!["test/default", "test/first", "test/explicit"];
    let server = tokio::spawn(serve(listener, Arc::clone(&provider)));

    prompt(home.path(), &url, &["--model", "test/first"]).await;
    let path = transcript(home.path());
    let id = path.file_stem().unwrap().to_str().unwrap().to_owned();
    assert_eq!(latest_usage_model(&path), "openrouter:test/first");

    prompt(home.path(), &url, &["--resume", &id]).await;
    prompt(
        home.path(),
        &url,
        &["--resume", &id, "--model", "test/explicit"],
    )
    .await;
    prompt(home.path(), &url, &["--resume", &id]).await;
    assert_eq!(latest_usage_model(&path), "openrouter:test/explicit");

    *provider.listed.lock().unwrap() = vec!["test/default"];
    prompt(home.path(), &url, &["--resume", &id]).await;
    assert_eq!(latest_usage_model(&path), "openrouter:test/default");

    *provider.listed.lock().unwrap() = vec!["test/default", "test/explicit"];
    prompt(home.path(), &url, &["--resume", &id]).await;
    assert_eq!(latest_usage_model(&path), "openrouter:test/explicit");

    server.abort();
    assert_eq!(
        *provider.completions.lock().unwrap(),
        [
            "test/first",
            "test/first",
            "test/explicit",
            "test/explicit",
            "test/default",
            "test/explicit",
        ]
    );
}
