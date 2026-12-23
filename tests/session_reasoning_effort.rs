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
        std::fs::create_dir(home.path().join(".kit")).unwrap();
        std::fs::write(
            home.path().join(".kit/config.toml"),
            "[titles]\nenabled = false\n",
        )
        .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/stream", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let mut bodies = Vec::new();
            for index in 0..7 {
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
                let content = match index {
                    0 => {
                        r#"{"kind":"pursue","title":"Review UI","rationale":"Check the layout","directive":"Measure labels"}"#
                    }
                    1 => "Blocked by clipping\non compact devices",

                    2 => {
                        r#"{"kind":"pursue","title":"Fix clipping","rationale":"The label is cut off","directive":"Inspect and correct label bounds"}"#
                    }
                    3 => "labels fixed",
                    4 | 5 => {
                        r#"{"kind":"yield","reason":"All label bounds checked; no further work in scope."}"#
                    }
                    _ => "hello",
                };
                let delta = serde_json::json!({"role":"assistant","content":content});
                let finish = "stop";
                let chunk = serde_json::json!({"id":"test","choices":[{"index":0,"delta":delta,"finish_reason":finish}]});
                let body = format!("data: {chunk}\n\ndata: [DONE]\n\n");
                stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
            }
            bodies
        });
        let mut session_id = None;
        let compact_first = initial_effort == "default";
        for (effort, persistent) in [(initial_effort, true), ("low", true), ("low", false)] {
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
                .arg(if compact_first && session_id.is_none() {
                    "/compact hello"
                } else {
                    "hello"
                })
                .stdin(Stdio::null())
                .kill_on_drop(true);
            if let Some(id) = &session_id {
                command.arg("--resume").arg(id);
                if !persistent {
                    command.arg("--persistent=false");
                }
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
            if persistent {
                assert_eq!(
                    answer.contains("labels fixed"),
                    session_id.is_none(),
                    "{answer}"
                );
                assert!(answer.contains("All label bounds checked"), "{answer}");
                assert_eq!(
                    answer.contains("Blocked by clipping\non compact devices"),
                    session_id.is_none(),
                    "{answer}"
                );
            } else {
                assert!(answer.contains("hello"), "{answer}");
            }
            if session_id.is_none() {
                let workspaces = std::fs::read_dir(home.path().join(".kit/sessions")).unwrap();
                let transcripts: Vec<_> = workspaces
                    .flat_map(|workspace| std::fs::read_dir(workspace.unwrap().path()).unwrap())
                    .filter_map(Result::ok)
                    .filter(|entry| entry.path().extension().is_some_and(|ext| ext == "jsonl"))
                    .collect();
                let mut children = 0;
                for entry in transcripts {
                    let path = entry.path();
                    let records = std::fs::read_to_string(&path).unwrap();
                    let first: serde_json::Value =
                        serde_json::from_str(records.lines().next().unwrap()).unwrap();
                    match first["item"]["metadata"]["dev.kit.session.origin"].as_str() {
                        Some("top_level") => {
                            assert!(session_id.is_none());
                            assert!(
                                records.contains("labels fixed")
                                    && records.contains("Blocked by clipping")
                            );
                            // Only explicit compaction may replace the transcript.
                            assert_eq!(
                                records.matches("\"replacement\":").count(),
                                usize::from(compact_first)
                            );
                            session_id =
                                Some(path.file_stem().unwrap().to_str().unwrap().to_owned());
                        }
                        Some("subagent") => {
                            children += 1;
                            assert!(records.contains("work_history"));
                        }
                        other => panic!("unexpected session origin: {other:?}"),
                    }
                }
                assert!(session_id.is_some());
                assert_eq!(children, 3);
            }
        }
        let bodies = tokio::time::timeout(Duration::from_secs(10), server)
            .await
            .unwrap()
            .unwrap();
        for (index, body) in bodies.into_iter().enumerate() {
            let messages = body["messages"].to_string();
            let discovering = matches!(index, 0 | 2 | 4 | 5);
            assert_eq!(messages.contains("Ultra mode:"), !discovering);
            assert_eq!(
                messages.contains("outcome of the entire assignment"),
                matches!(index, 1 | 3)
            );
            assert_eq!(messages.contains("work_history"), discovering);
            assert!(!body["tools"].to_string().contains("\"yield\""));
            if discovering {
                assert!(messages.contains("user_direction") && messages.contains("hello"));
                assert_eq!(messages.contains("Blocked by clipping"), index >= 2);
                assert!(!messages.contains("on compact devices"));
                assert_eq!(messages.contains("labels fixed"), index >= 4);
                assert!(!messages.contains("Inspect and correct label bounds"));
                let tools = body["tools"].as_array().unwrap();
                assert_eq!(tools.len(), 1);
                let compose = &tools[0]["function"];
                assert_eq!(compose["name"], "compose");
                let mut children: Vec<_> = compose["description"]
                    .as_str()
                    .unwrap()
                    .lines()
                    .filter_map(|line| {
                        line.strip_prefix("- `")
                            .and_then(|entry| entry.split_once("`: "))
                    })
                    .map(|(name, _)| name)
                    .collect();
                children.sort_unstable();
                assert_eq!(children, ["inspect", "read_file"]);
                assert!(messages.contains("Make no changes."));
            }
            if index == 1 {
                assert!(messages.contains("Measure labels"));
            }
            if index == 3 {
                assert!(messages.contains("hello"));
                assert!(!messages.contains("Blocked by clipping"));
                assert!(messages.contains("Inspect and correct label bounds"));
            }
            let expected = if initial_effort == "default" {
                serde_json::Value::Null
            } else {
                serde_json::json!(initial_effort)
            };
            assert_eq!(body["reasoning"]["effort"], expected);
        }
    }
}
