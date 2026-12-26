// Integration crate and its helpers are test-only. Placeholders stay denied.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]

use std::{fs, path::Path, process::Command};

use agentkit_core::{Item, ItemKind};

#[test]
fn typesafe_auth_environment_status_and_logout() {
    let home = tempfile::tempdir().unwrap();
    for (action, key, expected) in [
        (
            "status",
            "test-secret",
            "TypeSafe: configured via TYPESAFE_API_KEY.",
        ),
        ("status", "", "TypeSafe: not configured."),
        ("logout", "test-secret", "TYPESAFE_API_KEY remains active"),
        ("logout", "", "no saved key"),
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_kit"))
            .env("HOME", home.path())
            .env("TYPESAFE_API_KEY", key)
            .args(["auth", action, "typesafe", "--credential-store", "memory"])
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(stdout.contains(expected), "{stdout}");
        assert!(!stdout.contains("test-secret"));
        assert!(!String::from_utf8_lossy(&output.stderr).contains("test-secret"));
    }
}

#[cfg(unix)]
#[tokio::test]
async fn prompt_launches_stdio_mcp_only_on_discovery() {
    use serde_json::{Value, json};

    async fn inference(axum::Json(body): axum::Json<Value>) -> impl axum::response::IntoResponse {
        let last = body["messages"].as_array().unwrap().last().unwrap();
        let (delta, reason) = if last["role"] == "user"
            && last["content"].to_string().contains("RUN_MCP_DISCOVERY")
        {
            let args = json!({"script": "return tool_search({query: \"mcp\"})"});
            (
                json!({"role":"assistant", "tool_calls":[{
                    "index":0, "id":"discover-mcp", "type":"function",
                    "function":{"name":"compose", "arguments":args.to_string()}
                }]}),
                "tool_calls",
            )
        } else {
            (json!({"role":"assistant", "content":"finished"}), "stop")
        };
        let chunk =
            json!({"id":"local", "choices":[{"index":0, "delta":delta, "finish_reason":reason}]});
        (
            [("content-type", "text/event-stream")],
            format!("data: {chunk}\n\ndata: [DONE]\n\n"),
        )
    }

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/stream", listener.local_addr().unwrap());
    let provider = tokio::spawn(async move {
        axum::serve(
            listener,
            axum::Router::new().fallback(axum::routing::post(inference)),
        )
        .await
        .unwrap();
    });
    let root = tempfile::tempdir().unwrap();
    let marker = root.path().join("launched");
    // The command exits immediately: only the process launch matters here.
    let config = json!({"mcpServers":{"fixture":{"command":"/usr/bin/touch", "args":[marker]}}});
    fs::write(root.path().join(".mcp.json"), config.to_string()).unwrap();
    for (prompt, launched) in [("hello", false), ("RUN_MCP_DISCOVERY", true)] {
        let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_kit"))
            .env_clear()
            .env("HOME", root.path())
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
                "--root",
            ])
            .arg(root.path())
            .arg(prompt)
            .output()
            .await
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        assert_eq!(marker.exists(), launched, "{prompt}: {output:?}");
    }
    provider.abort();
}

fn write_session(home: &Path, root: &Path, id: &str) -> std::path::PathBuf {
    let root = root.canonicalize().unwrap();
    let identity = blake3::hash(root.as_os_str().as_encoded_bytes());
    let directory = home
        .join(".kit/sessions")
        .join(format!("w-{}", identity.to_hex()));
    fs::create_dir_all(&directory).unwrap();
    let record = serde_json::json!({
        "schema_version": 3,
        "session_id": id,
        "generation": 1,
        "workspace_root": root,
        "item": Item::text(ItemKind::User, "Generated title"),
    });
    fs::write(
        directory.join(format!("{id}.jsonl")),
        format!("{}\n", serde_json::to_string(&record).unwrap()),
    )
    .unwrap();
    directory.join(format!("{id}.metadata.json"))
}

#[cfg(feature = "tui")]
#[test]
fn tui_resume_picker_empty_workspace_exits_without_starting_a_session() {
    let home = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_kit"));
    command
        .env("HOME", home.path())
        .args(["tui", "--resume", "--root"])
        .arg(root.path())
        .args(["--credential-store", "memory"]);
    let output = command.output().unwrap();
    assert!(output.status.success(), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("no resumable sessions for workspace"),
        "{output:?}"
    );
    assert!(!home.path().join(".kit/sessions").exists());
}

#[cfg(feature = "tui")]
#[test]
fn tui_resume_picker_uses_configured_root_and_reports_catalog_errors() {
    let home = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let config_dir = home.path().join(".kit");
    fs::create_dir_all(&config_dir).unwrap();
    fs::write(
        config_dir.join("config.toml"),
        format!("root = {:?}\n", root.path()),
    )
    .unwrap();
    let run = || {
        Command::new(env!("CARGO_BIN_EXE_kit"))
            .env("HOME", home.path())
            .args(["tui", "--resume", "--credential-store", "memory"])
            .output()
            .unwrap()
    };
    let output = run();
    assert!(output.status.success(), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stderr)
            .contains(root.path().canonicalize().unwrap().to_str().unwrap()),
        "{output:?}"
    );
    assert!(!config_dir.join("sessions").exists());
    fs::write(config_dir.join("sessions"), "not a directory").unwrap();
    let output = run();
    assert!(!output.status.success(), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("could not list sessions for"),
        "{output:?}"
    );
    assert_eq!(
        fs::read_to_string(config_dir.join("sessions")).unwrap(),
        "not a directory"
    );
}

#[test]
fn terminal_auth_arguments_run_login_from_acp_server_invocations() {
    let home = tempfile::tempdir().unwrap();

    for command in ["acp", "serve"] {
        let output = Command::new(env!("CARGO_BIN_EXE_kit"))
            .env("HOME", home.path())
            .args([
                command,
                "--credential-store",
                "memory",
                "--terminal-auth-login",
                "openai",
            ])
            .output()
            .unwrap();

        assert!(!output.status.success(), "{command} unexpectedly started");
        assert!(output.stdout.is_empty());
        assert!(
            String::from_utf8_lossy(&output.stderr)
                .contains("provider login cannot use memory credential storage"),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

#[test]
fn sessions_rejects_missing_and_non_directory_roots() {
    let home = tempfile::tempdir().unwrap();
    let missing = home.path().join("missing");
    let output = Command::new(env!("CARGO_BIN_EXE_kit"))
        .env("HOME", home.path())
        .args(["sessions", "--root"])
        .arg(&missing)
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert!(String::from_utf8_lossy(&output.stderr).contains("could not resolve workspace root"));

    let file = home.path().join("workspace-file");
    fs::write(&file, b"not a directory").unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_kit"))
        .env("HOME", home.path())
        .args(["sessions", "--root"])
        .arg(&file)
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("is not a directory"));
}

#[test]
fn sessions_rename_sets_replaces_lists_and_clears_a_display_name() {
    let home = tempfile::tempdir().unwrap();
    let root = home.path().join("project");
    fs::create_dir(&root).unwrap();
    let metadata = write_session(home.path(), &root, "s-abc123");

    let renamed = Command::new(env!("CARGO_BIN_EXE_kit"))
        .env("HOME", home.path())
        .args([
            "sessions",
            "rename",
            "s-abc123",
            "  OAuth token bug  ",
            "--root",
        ])
        .arg(&root)
        .output()
        .unwrap();
    assert!(renamed.status.success(), "{:?}", renamed);
    assert_eq!(
        String::from_utf8(renamed.stdout).unwrap(),
        "Renamed session s-abc123 to \"OAuth token bug\"\n"
    );
    assert_eq!(
        fs::read_to_string(&metadata).unwrap(),
        "{\"display_name\":\"OAuth token bug\"}\n"
    );

    let listed = Command::new(env!("CARGO_BIN_EXE_kit"))
        .env("HOME", home.path())
        .args(["sessions", "--root"])
        .arg(&root)
        .output()
        .unwrap();
    assert!(listed.status.success());
    let listing = String::from_utf8(listed.stdout).unwrap();
    assert!(
        listing.contains("s-abc123\tOAuth token bug\tGenerated title"),
        "{listing}"
    );

    let replaced = Command::new(env!("CARGO_BIN_EXE_kit"))
        .env("HOME", home.path())
        .args(["sessions", "--root"])
        .arg(&root)
        .args(["rename", "s-abc123", "Auth refresh"])
        .output()
        .unwrap();
    assert!(replaced.status.success(), "{:?}", replaced);
    assert_eq!(
        fs::read_to_string(&metadata).unwrap(),
        "{\"display_name\":\"Auth refresh\"}\n"
    );

    let cleared = Command::new(env!("CARGO_BIN_EXE_kit"))
        .env("HOME", home.path())
        .args(["sessions", "rename", "s-abc123", "--clear", "--root"])
        .arg(&root)
        .output()
        .unwrap();
    assert!(cleared.status.success(), "{:?}", cleared);
    assert_eq!(
        String::from_utf8(cleared.stdout).unwrap(),
        "Cleared name for session s-abc123\n"
    );
    assert_eq!(fs::read_to_string(metadata).unwrap(), "{}\n");
}

#[cfg(windows)]
#[test]
fn windows_config_uses_user_profile_unless_home_is_set() {
    let profile = tempfile::tempdir().unwrap();
    let home = tempfile::tempdir().unwrap();
    for (directory, value) in [(profile.path(), "native"), (home.path(), "override")] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_kit"));
        command
            .env("USERPROFILE", profile.path())
            .env_remove("HOME");
        if directory == home.path() {
            command.env("HOME", directory);
        }
        let output = command
            .args(["config", "set", "model", value])
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        let config = fs::read_to_string(directory.join(".kit/config.toml")).unwrap();
        assert!(config.contains(value), "{config}");
    }
}

#[test]
fn config_commands_report_disk_errors_and_preserve_missing_unsets() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join(".kit/config.toml");
    let run = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_kit"))
            .env("HOME", home.path())
            .args(args)
            .output()
            .unwrap()
    };
    let output = run(&["config", "unset", "missing"]);
    assert!(output.status.success(), "{:?}", output);
    assert!(output.stdout.is_empty());
    assert!(!home.path().join(".kit").exists());

    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let original = "# keep formatting\r\nmodel = 'old'\r\n";
    fs::write(&path, original).unwrap();
    let output = run(&["config", "unset", "missing"]);
    assert!(output.status.success(), "{:?}", output);
    assert!(output.stdout.is_empty());
    assert_eq!(fs::read_to_string(&path).unwrap(), original);

    // A directory at the config path is a real filesystem failure, not a
    // parse or argument error. Both mutating commands must exit unsuccessfully.
    fs::remove_file(&path).unwrap();
    fs::create_dir(&path).unwrap();
    for args in [
        vec!["config", "set", "model", "new"],
        vec!["config", "unset", "model"],
    ] {
        let output = run(&args);
        assert!(!output.status.success());
        assert!(output.stdout.is_empty());
        assert!(!output.stderr.is_empty());
        assert!(path.is_dir());
    }
}

#[test]
fn partial_subagent_config_starts_acp_and_can_be_repaired() {
    let home = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let path = home.path().join(".kit/config.toml");
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let source = "[acp.claude]\ncommand = 'true'\n[subagent.harnesses.\"acp.claude\".models]\nfable = 'example-model'\n";
    fs::write(&path, source).unwrap();
    let run = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_kit"))
            .env("HOME", home.path())
            .current_dir(root.path())
            .args(args)
            .output()
            .unwrap()
    };
    let output = run(&["acp", "--credential-store", "memory"]);
    assert!(output.status.success(), "{output:?}");
    let warning = String::from_utf8_lossy(&output.stderr);
    assert!(
        warning.contains("subagent.harness is missing; using built-in acp.kit"),
        "{warning}"
    );
    assert!(
        warning.contains("kit config set subagent.harness acp.kit"),
        "{warning}"
    );
    assert!(warning.contains(path.to_str().unwrap()), "{warning}");
    assert!(
        output.stdout.is_empty(),
        "warnings must not corrupt ACP stdout"
    );
    assert_eq!(fs::read_to_string(&path).unwrap(), source);
    let repair = run(&["config", "set", "subagent.harness", "acp.claude"]);
    assert!(repair.status.success(), "{repair:?}");
    let output = run(&["acp", "--credential-store", "memory"]);
    assert!(output.status.success(), "{output:?}");
    assert!(!String::from_utf8_lossy(&output.stderr).contains("subagent.harness is missing"));
}

#[cfg(windows)]
#[tokio::test]
async fn windows_acp_initializes_with_native_and_explicit_home() {
    use std::{process::Stdio, time::Duration};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::time::timeout;

    const WAIT: Duration = Duration::from_secs(20);

    for (explicit_home, config) in [(false, false), (true, false), (true, true)] {
        let profile = tempfile::tempdir().unwrap();
        let home = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        if config {
            fs::create_dir(home.path().join(".kit")).unwrap();
            fs::write(home.path().join(".kit/config.toml"), "").unwrap();
        }
        let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_kit"));
        command
            .env_remove("HOME")
            .env("USERPROFILE", profile.path());
        if explicit_home {
            command.env("HOME", home.path());
        }
        let mut child = command
            .current_dir(root.path())
            .args([
                "acp",
                "--protocol-version",
                "1",
                "--credential-store",
                "memory",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let request = serde_json::json!({
            "jsonrpc": "2.0", "id": 1, "method": "initialize",
            "params": {"protocolVersion": 1, "clientCapabilities": {}}
        });
        let mut stdin = child.stdin.take().unwrap();
        stdin
            .write_all(format!("{request}\n").as_bytes())
            .await
            .unwrap();
        let mut stdout = BufReader::new(child.stdout.take().unwrap()).lines();
        let line = timeout(WAIT, stdout.next_line())
            .await
            .expect("ACP initialize timed out")
            .unwrap()
            .expect("ACP exited without a response");
        drop(stdin);
        let status = timeout(WAIT, child.wait())
            .await
            .expect("ACP did not exit after EOF")
            .unwrap();
        assert!(status.success(), "{status}");
        let response: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(response["id"], 1);
        assert_eq!(response["result"]["protocolVersion"], 1);
    }
}
