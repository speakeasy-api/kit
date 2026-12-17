#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]

use std::{process::Stdio, time::Duration};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[tokio::test]
async fn cli_resume_restores_effort_instead_of_changed_process_default() {
    for initial_effort in ["high", "default"] {
        let home = tempfile::tempdir().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/stream", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let mut bodies = Vec::new();
            for index in 0..3 {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                let mut buffer = [0; 4096];
                loop {
                    let n = stream.read(&mut buffer).await.unwrap();
                    assert!(n > 0);
                    request.extend_from_slice(&buffer[..n]);
                    if let Some(end) = request.windows(4).position(|s| s == b"\r\n\r\n") {
                        let headers = String::from_utf8_lossy(&request[..end]);
                        let length: usize = headers
                            .lines()
                            .find_map(|line| {
                                let (name, value) = line.split_once(':')?;
                                name.eq_ignore_ascii_case("content-length")
                                    .then(|| value.trim().parse().unwrap())
                            })
                            .unwrap();
                        if request.len() >= end + 4 + length {
                            bodies.push(
                                serde_json::from_slice::<serde_json::Value>(
                                    &request[end + 4..end + 4 + length],
                                )
                                .unwrap(),
                            );
                            break;
                        }
                    }
                }
                let (delta, finish) = if index == 1 {
                    (
                        serde_json::json!({"role":"assistant","tool_calls":[{"index":0,"id":"end","type":"function","function":{"name":"yield","arguments":r#"{"reason":"private reason"}"#}}]}),
                        "tool_calls",
                    )
                } else {
                    (
                        serde_json::json!({"role":"assistant","content":"hello"}),
                        "stop",
                    )
                };
                let chunk = serde_json::json!({"id":"test","choices":[{"index":0,"delta":delta,"finish_reason":finish}]});
                let body = format!("data: {chunk}\n\ndata: [DONE]\n\n");
                stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
            }
            bodies
        });
        let mut session_id = None;
        for effort in [initial_effort, "low"] {
            let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_kit"));
            command
                .env_clear()
                .env("HOME", home.path())
                .env("PATH", "/usr/bin:/bin")
                .env("OPENROUTER_API_KEY", "local-test-key")
                .env("OPENROUTER_BASE_URL", &url)
                .args([
                    "prompt",
                    "--provider",
                    "openrouter",
                    "--model",
                    "test/model",
                    "--credential-store",
                    "memory",
                    "--reasoning-effort",
                    effort,
                    "--root",
                ])
                .arg(home.path())
                .arg("hello")
                .stdin(Stdio::null())
                .kill_on_drop(true);
            if let Some(id) = &session_id {
                command.arg("--resume").arg(id).arg("--persistent=false");
            } else {
                command.args(["--ultra", "--persistent"]);
            }
            let output = tokio::time::timeout(Duration::from_secs(30), command.output())
                .await
                .expect("local prompt must settle")
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            let answer = String::from_utf8_lossy(&output.stdout);
            assert!(answer.contains("hello") && !answer.contains("private reason"));
            if session_id.is_none() {
                let workspaces = std::fs::read_dir(home.path().join(".kit/sessions")).unwrap();
                let transcripts: Vec<_> = workspaces
                    .flat_map(|workspace| std::fs::read_dir(workspace.unwrap().path()).unwrap())
                    .filter_map(Result::ok)
                    .filter(|entry| entry.path().extension().is_some_and(|ext| ext == "jsonl"))
                    .collect();
                assert_eq!(transcripts.len(), 1);
                session_id = Some(
                    transcripts[0]
                        .path()
                        .file_stem()
                        .unwrap()
                        .to_str()
                        .unwrap()
                        .to_owned(),
                );
            }
        }
        let bodies = tokio::time::timeout(Duration::from_secs(10), server)
            .await
            .unwrap()
            .unwrap();
        for (index, body) in bodies.into_iter().enumerate() {
            let messages = body["messages"].to_string();
            assert!(messages.contains("Ultra mode:"));
            assert_eq!(
                messages.contains("You are operating in Persistent mode."),
                index < 2
            );
            assert_eq!(
                messages.contains("Continue pursuing the user's goal."),
                index == 1
            );
            assert!(!messages.contains("private reason"));
            assert_eq!(
                body["tools"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|tool| tool["function"]["name"] == "yield"),
                index < 2
            );
            let expected = if initial_effort == "default" {
                serde_json::Value::Null
            } else {
                serde_json::json!(initial_effort)
            };
            assert_eq!(body["reasoning"]["effort"], expected);
        }
    }
}
