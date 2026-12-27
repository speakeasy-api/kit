// Local HTTP fixture exercises the real prompt process without provider access.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
use std::{process::Stdio, time::Duration};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const WAIT_RELEASE: &str =
    "i=0; while [ ! -f release ] && [ $i -lt 250 ]; do sleep 0.02; i=$((i+1)); done";

#[cfg(unix)]
async fn open_exit_pipe(path: &std::path::Path) -> tokio::net::unix::pipe::Receiver {
    let status = tokio::process::Command::new("/bin/sh")
        .args(["-c", "mkfifo \"$1\"", "--"])
        .arg(path)
        .status()
        .await
        .unwrap();
    assert!(status.success(), "mkfifo failed for {}", path.display());
    tokio::net::unix::pipe::OpenOptions::new()
        .open_receiver(path)
        .unwrap()
}

#[cfg(unix)]
async fn wait_for_pipe_ready(receiver: &tokio::net::unix::pipe::Receiver) {
    tokio::time::timeout(Duration::from_secs(15), async {
        let mut received = Vec::new();
        let mut buf = [0u8; 64];
        loop {
            match receiver.try_read(&mut buf) {
                Ok(0) => {
                    // Before the shell opens the write end, O_NONBLOCK reads return 0.
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Ok(n) => {
                    received.extend_from_slice(&buf[..n]);
                    if received.windows(5).any(|w| w == b"ready") {
                        break;
                    }
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Err(error) => panic!("exit pipe read failed: {error}"),
            }
        }
    })
    .await
    .expect("owned shell did not open exit pipe");
}

#[cfg(unix)]
async fn wait_for_pipe_eof(receiver: &tokio::net::unix::pipe::Receiver) -> bool {
    tokio::time::timeout(Duration::from_secs(2), async {
        let mut buf = [0u8; 64];
        loop {
            match receiver.try_read(&mut buf) {
                Ok(0) => break,
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Err(error) => panic!("exit pipe read failed: {error}"),
            }
        }
    })
    .await
    .is_ok()
}

async fn run_background_case(background: Option<serde_json::Value>, scenario: &'static str) {
    let detached = background.is_some();
    #[cfg(unix)]
    let is_signal = scenario == "TERM" || scenario == "INT";
    let home = tempfile::tempdir().unwrap();
    std::fs::create_dir(home.path().join(".kit")).unwrap();
    std::fs::write(
        home.path().join(".kit/config.toml"),
        "[titles]\nenabled = false\n",
    )
    .unwrap();
    #[cfg(unix)]
    let exit_pipe = if is_signal {
        Some(open_exit_pipe(&home.path().join("exit-pipe")).await)
    } else {
        None
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/stream", listener.local_addr().unwrap());
    let root = home.path().to_path_buf();
    let (paused_tx, paused_rx) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let mut paused_tx = Some(paused_tx);
        let disconnect = scenario == "disconnect";
        let mut original = None;
        for attempt in 0_usize..if detached || disconnect { 3 } else { 2 } {
            let turn = attempt.saturating_sub(usize::from(disconnect));
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut buffer = [0; 4096];
            let body = loop {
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
                        break serde_json::from_slice::<serde_json::Value>(
                            &request[end + 4..end + 4 + length],
                        )
                        .unwrap();
                    }
                }
            };
            if disconnect && attempt == 0 {
                original = Some(body);
                // End a valid SSE body after visible output, before a finish reason.
                stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\ndata: {\"id\":\"cut\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"DISCARDED_PARTIAL\"}}]}\n\n").await.unwrap();
                continue;
            }
            if let Some(first) = original.take() {
                assert_eq!(body, first);
                assert!(!root.join("effects").exists());
            }
            assert!(!body.to_string().contains("DISCARDED_PARTIAL"));
            let mut release_after_response = false;
            let (delta, reason) = if turn == 0 {
                // Detached cases gate on `release` written once the mock receives
                // the pending-tool turn, preventing scheduling races and letting
                // numeric `background: 1` cross its 1-second detach threshold.
                let mut args = if detached {
                    serde_json::json!({
                        "script": format!("return shell({{command: \"{WAIT_RELEASE}; echo BACKGROUND_RESULT\", timeout_seconds: 5}})")
                    })
                } else {
                    serde_json::json!({
                        "script": "return shell({command: \"echo BACKGROUND_RESULT\", timeout_seconds: 5})"
                    })
                };
                match scenario {
                    "disconnect" => {
                        args["script"] = serde_json::json!(
                            r#"return shell({command: "echo once >> effects; echo BACKGROUND_RESULT"})"#
                        );
                    }
                    "failure" => {
                        args["script"] = serde_json::json!(format!(
                            "_ = shell({{command: \"{WAIT_RELEASE}\", timeout_seconds: 5}})\nreturn fail(\"BACKGROUND_RESULT\", \"expected local failure\")"
                        ))
                    }
                    "race" => {
                        args["script"] = serde_json::json!(format!(
                            "return shell({{command: \"{WAIT_RELEASE}; echo BACKGROUND_RESULT; touch completed\", timeout_seconds: 5}})"
                        ))
                    }
                    "TERM" | "INT" => {
                        args["script"] = serde_json::json!(
                            "return shell({command: \"exec 3>exit-pipe; printf 'ready\\n' >&3; sleep 4; touch orphan-canary\", timeout_seconds: 6})"
                        )
                    }
                    _ => {}
                }
                if let Some(background) = &background {
                    args["background"] = background.clone();
                }
                (
                    serde_json::json!({"role":"assistant", "tool_calls":[{"index":0,"id":"background-test","type":"function","function":{"name":body["tools"][0]["function"]["name"],"arguments":args.to_string()}}]}),
                    "tool_calls",
                )
            } else if detached && turn == 1 {
                if scenario == "race" {
                    // Release the task only after the empty final model turn
                    // has started; keep its response open until completion.
                    std::fs::write(root.join("release"), "go").unwrap();
                    wait_for_file(&root.join("completed")).await;
                } else if scenario == "success" || scenario == "failure" {
                    release_after_response = true;
                }
                let _ = paused_tx.take().unwrap().send(());
                (serde_json::json!({"role":"assistant","content":""}), "stop")
            } else {
                assert!(
                    body["messages"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|message| message["role"] != "assistant"
                            && message.to_string().contains("BACKGROUND_RESULT")),
                    "completion must reach the resumed model turn"
                );
                (
                    serde_json::json!({"role":"assistant","content":"RESUMED_FINAL_ANSWER"}),
                    "stop",
                )
            };
            let chunk = serde_json::json!({"id":"mock","choices":[{"index":0,"delta":delta,"finish_reason":reason}]});
            let response = format!("data: {chunk}\n\ndata: [DONE]\n\n");
            stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}", response.len()).as_bytes()).await.unwrap();
            if release_after_response {
                std::fs::write(root.join("release"), "go").unwrap();
            }
        }
    });
    let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_kit"));
    command
        .env_clear()
        .env("HOME", home.path())
        .env("PATH", "/usr/bin:/bin")
        .env("TOKIO_WORKER_THREADS", "2")
        .env("OPENROUTER_API_KEY", "local-test-key")
        .env("OPENROUTER_BASE_URL", url)
        .args([
            "prompt",
            "--provider",
            "openrouter",
            "--model",
            "test/model",
            "--credential-store",
            "memory",
            "--root",
        ])
        .arg(home.path())
        .arg("hello")
        .stdin(Stdio::null())
        .kill_on_drop(true);
    command.stdout(Stdio::piped()).stderr(Stdio::piped());
    let child = command.spawn().unwrap();
    #[cfg(unix)]
    if is_signal {
        tokio::time::timeout(Duration::from_secs(15), paused_rx)
            .await
            .unwrap()
            .unwrap();
        wait_for_pipe_ready(exit_pipe.as_ref().unwrap()).await;
        let pid = child.id().unwrap().to_string();
        assert!(
            tokio::process::Command::new("/bin/kill")
                .args([format!("-{scenario}"), pid])
                .status()
                .await
                .unwrap()
                .success()
        );
    }
    let output = tokio::time::timeout(Duration::from_secs(15), child.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    #[cfg(unix)]
    if is_signal {
        server.abort();
        // Waiting for FIFO EOF proves the shell and any child holding fd 3 exited
        // without relying on PID reuse or sleeping for the full canary window.
        let exited = wait_for_pipe_eof(exit_pipe.as_ref().unwrap()).await;
        let orphaned = home.path().join("orphan-canary").exists();
        assert!(!output.status.success(), "signal must not report success");
        assert!(
            exited && !orphaned,
            "{scenario} left the owned shell descendant alive"
        );
        return;
    }
    if scenario == "disconnect" {
        assert!(output.status.success(), "{stdout} {stderr}");
        assert!(!stdout.contains("DISCARDED_PARTIAL"));
        assert_eq!(
            std::fs::read_to_string(home.path().join("effects"))
                .unwrap()
                .lines()
                .collect::<Vec<_>>(),
            ["once"]
        );
    }
    if !output.status.success() || !stdout.contains("RESUMED_FINAL_ANSWER") {
        server.abort();
        panic!("detached={detached}: {stdout}\n{stderr}");
    }
    tokio::time::timeout(Duration::from_secs(1), server)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn prompt_delivers_background_completion_before_exit() {
    let mut cases = vec![
        (Some(serde_json::json!(true)), "success"),
        (Some(serde_json::json!(1)), "success"),
        (None, "success"),
        (None, "disconnect"),
        (Some(serde_json::json!(true)), "failure"),
        (Some(serde_json::json!(true)), "race"),
    ];
    if cfg!(unix) {
        cases.extend([
            (Some(serde_json::json!(true)), "TERM"),
            (Some(serde_json::json!(true)), "INT"),
        ]);
    }
    let mut set = tokio::task::JoinSet::new();
    for (background, scenario) in cases {
        set.spawn(run_background_case(background, scenario));
    }
    let mut first_error = None;
    while let Some(outcome) = set.join_next().await {
        if let Err(error) = outcome
            && first_error.is_none()
        {
            first_error = Some(error);
        }
    }
    if let Some(error) = first_error {
        std::panic::resume_unwind(error.into_panic());
    }
}

async fn wait_for_file(path: &std::path::Path) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !path.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

#[cfg(unix)]
async fn cancel_during_startup(signals: &[&str]) {
    let home = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/chat/completions", listener.local_addr().unwrap());
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        let mut buffer = [0; 1024];
        while !request.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
            let n = stream.read(&mut buffer).await.unwrap();
            assert!(n > 0);
            request.extend_from_slice(&buffer[..n]);
        }
        assert!(request.starts_with(b"GET /models "));
        entered_tx.send(()).unwrap();
        // Keep provider startup pending until AFTER the process exits. There is
        // no model response, credential backend, or external network request.
        let _ = release_rx.await;
        drop(stream);
    });
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_kit"))
        .env_clear()
        .env("HOME", home.path())
        .env("PATH", "/usr/bin:/bin")
        .env("OPENROUTER_API_KEY", "local-test-key")
        .env("OPENROUTER_BASE_URL", url)
        .args([
            "prompt",
            "--provider",
            "openrouter",
            "--model",
            "test/model",
            "--credential-store",
            "memory",
            "--root",
        ])
        .arg(home.path())
        .arg("hello")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(15), entered_rx)
        .await
        .unwrap()
        .unwrap();
    for signal in signals {
        if child.try_wait().unwrap().is_some() {
            break;
        }
        let pid = child.id().unwrap().to_string();
        // A second signal may race the already-completing process.
        let _ = tokio::process::Command::new("/bin/kill")
            .args([*signal, &pid])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .await
            .unwrap();
    }
    let output = tokio::time::timeout(Duration::from_secs(3), child.wait_with_output()).await;
    let _ = release_tx.send(());
    server.await.unwrap();
    let output = output
        .expect("signal must exit without waiting for startup metadata")
        .unwrap();
    assert!(!output.status.success());
}

#[cfg(unix)]
#[tokio::test]
async fn startup_signals_do_not_wait_for_metadata() {
    // These each launch a full CLI runtime; keep the scenarios sequential rather
    // than multiplying process startup load in the integration test runner.
    for signals in [&["-TERM"][..], &["-INT"][..], &["-TERM", "-TERM"][..]] {
        cancel_during_startup(signals).await;
    }
}
