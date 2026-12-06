#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::disallowed_methods,
        clippy::disallowed_macros
    )
)]
use super::*;

fn config() -> Config {
    Config {
        token_file: PathBuf::from("/run/identity/token"),
        expected_issuer: "https://issuer.example/tenant".into(),
        token_endpoint: "https://issuer.example/tenant/token".into(),
        resource: "https://resource.example/mcp".into(),
        ..Default::default()
    }
}

#[test]
fn rejects_unsafe_configuration_before_credentials() {
    assert!(config().validate().is_ok());
    for endpoint in [
        "http://issuer.example/token",
        "https://other.example/token",
        "https://secret@issuer.example/token",
        "https://issuer.example/token#fragment",
    ] {
        let mut candidate = config();
        candidate.token_endpoint = endpoint.into();
        assert!(Session::new(candidate).is_err());
    }
    let mut candidate = config();
    candidate.token_file = PathBuf::from("relative/token");
    assert!(Session::new(candidate).is_err());
}

#[tokio::test]
async fn file_reopens_and_malformed_tokens_are_redacted() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("token");
    assert!(read_assertion(&path).await.is_err());
    for value in ["aaa.bbb.ccc", "ddd.eee.fff"] {
        std::fs::write(&path, format!("{value}\n")).unwrap();
        assert_eq!(read_assertion(&path).await.unwrap().as_str(), value);
    }
    for value in ["", "secret", "a..b", "a.b.c.d", "a. b.c", "a.b.c\nsecret"] {
        std::fs::write(&path, value).unwrap();
        assert_eq!(
            read_assertion(&path).await.err().unwrap(),
            "invalid workload assertion"
        );
    }
    std::fs::write(&path, vec![b'a'; MAX_BYTES + 1]).unwrap();
    assert_eq!(
        read_assertion(&path).await.err().unwrap(),
        "workload assertion exceeds size limit"
    );
    assert!(read_assertion(dir.path()).await.is_err());
}

#[cfg(unix)]
#[tokio::test]
async fn projected_symlink_rotation_is_supported() {
    use std::os::unix::fs::symlink;
    let dir = tempfile::tempdir().unwrap();
    for (version, value) in [("v1", "aaa.bbb.ccc"), ("v2", "ddd.eee.fff")] {
        std::fs::create_dir(dir.path().join(version)).unwrap();
        std::fs::write(dir.path().join(version).join("token"), value).unwrap();
    }
    symlink("v1", dir.path().join("..data")).unwrap();
    symlink("..data/token", dir.path().join("token")).unwrap();
    assert_eq!(
        read_assertion(&dir.path().join("token"))
            .await
            .unwrap()
            .as_str(),
        "aaa.bbb.ccc"
    );
    symlink("v2", dir.path().join("..data-next")).unwrap();
    std::fs::rename(dir.path().join("..data-next"), dir.path().join("..data")).unwrap();
    assert_eq!(
        read_assertion(&dir.path().join("token"))
            .await
            .unwrap()
            .as_str(),
        "ddd.eee.fff"
    );
}

#[test]
fn response_requires_bearer_fields_and_unsigned_expiry() {
    for body in [
        r#"{"access_token":"secret","expires_in":60}"#,
        r#"{"access_token":"secret","token_type":"Bearer","expires_in":-1}"#,
    ] {
        assert!(serde_json::from_str::<Token>(body).is_err());
    }
}

#[tokio::test]
async fn expiry_and_clock_rollback_reacquire_without_stale_fallback() {
    for expired in [false, true] {
        let mut session = Session::new(config()).unwrap();
        let now = SystemTime::now();
        *session.cached.lock().await = Some(Cached {
            value: Acquisition(Arc::new(Zeroizing::new("must-not-escape".into()))),
            acquired: if expired {
                now - Duration::from_secs(60)
            } else {
                now + Duration::from_secs(60)
            },
            refresh_at: if expired {
                now
            } else {
                now + Duration::from_secs(60)
            },
        });
        // A failed discovery must not expose a stale cache. This invalid URL
        // exercises the real pre-network validation boundary without an issuer.
        session.config.expected_issuer = "http://issuer.example".into();
        assert!(session.token().await.is_err());
        assert!(session.cached.lock().await.is_none());
    }
}

#[tokio::test]
async fn caches_are_resource_local_and_invalidatable() {
    let first = Session::new(config()).unwrap();
    let mut second_config = config();
    second_config.resource = "https://resource.example/other-mcp".into();
    let second = Session::new(second_config).unwrap();
    let now = SystemTime::now();
    *first.cached.lock().await = Some(Cached {
        value: Acquisition(Arc::new(Zeroizing::new("first-resource-token".into()))),
        acquired: now,
        refresh_at: now + Duration::from_secs(60),
    });
    assert!(second.cached.lock().await.is_none());
    let (a, b) = tokio::join!(first.token(), first.token());
    assert_eq!(a.unwrap(), "first-resource-token");
    assert_eq!(b.unwrap(), "first-resource-token");
    first
        .invalidate_acquisition(&first.acquisition().await.unwrap())
        .await;
    assert!(first.cached.lock().await.is_none());
}

#[test]
fn explicit_configuration_and_extensions_are_strict() {
    let mut candidate = config();
    candidate.endpoint_mode = EndpointMode::Explicit;
    candidate.expected_issuer.clear();
    candidate.resource = "urn:example:inference".into();
    assert!(candidate.validate().is_ok());
    candidate
        .extensions
        .insert("federation_policy_id".into(), "example".into());
    assert!(candidate.validate().is_ok());
    for key in [
        "grant_type",
        "subject_token",
        "assertion",
        "requested_token_type",
        "client_secret",
        "client_assertion",
        "resource",
        "scope",
        "Authorization",
        "actor_token",
    ] {
        candidate.extensions.insert(key.into(), "no".into());
        assert!(candidate.validate().is_err(), "{key}");
        candidate.extensions.remove(key);
    }
    for endpoint in [
        "http://issuer.example/token",
        "https://issuer.example/token?secret=value",
        "https://user@issuer.example/token",
        "https://issuer.example/token#part",
    ] {
        candidate.token_endpoint = endpoint.into();
        assert!(candidate.validate().is_err());
    }
    let decoded: Config = serde_json::from_value(serde_json::json!({
        "tokenFile":"/run/identity/token", "tokenEndpoint":"https://issuer.example/token",
        "endpointMode":"explicit", "grant":"tokenExchange"
    }))
    .unwrap();
    assert!(decoded.validate().is_ok());
    assert!(decoded.grant == Grant::TokenExchange);
    assert!(config().grant == Grant::JwtBearer);
    candidate = decoded;
    candidate
        .extensions
        .insert("custom".into(), "x".repeat(1025));
    assert!(candidate.validate().is_err());
}

#[test]
fn token_command_is_an_exclusive_absolute_source() {
    let executable = std::env::current_exe()
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    let mut candidate = config();
    candidate.token_command = vec![executable.clone()];
    assert!(candidate.validate().is_err(), "both sources configured");
    candidate.token_file = PathBuf::new();
    assert!(candidate.validate().is_ok());
    candidate.token_command = vec![];
    assert!(candidate.validate().is_err(), "no source configured");
    for argv in [
        vec!["mint".to_string()],
        vec![executable.clone(), "nul\0".into()],
        vec![executable.clone(), "a".repeat(MAX_COMMAND_ARG_BYTES + 1)],
        std::iter::repeat_n(executable, MAX_COMMAND_ARGS + 1).collect(),
    ] {
        candidate.token_command = argv;
        assert!(candidate.validate().is_err());
    }
}

#[test]
fn command_env_names_are_restricted() {
    for name in ["ACTIONS_ID_TOKEN_REQUEST_URL", "A1", "_X"] {
        assert!(valid_env_name(name), "{name}");
    }
    for name in ["WorkloadSecret", "lower"] {
        assert!(valid_env_name(name), "{name}");
    }
    for name in ["", "1A", "A-B", "A B", "A=B"] {
        assert!(!valid_env_name(name), "{name}");
    }
}

#[cfg(unix)]
mod command {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    fn script(dir: &std::path::Path, body: &str) -> Vec<String> {
        script_with_args(dir, body, &[])
    }

    /// Paths reach the script as quoted arguments, never interpolated source.
    fn script_with_args(
        dir: &std::path::Path,
        body: &str,
        args: &[&std::path::Path],
    ) -> Vec<String> {
        let path = dir.join("mint");
        std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::iter::once(path.as_path())
            .chain(args.iter().copied())
            .map(|path| path.to_string_lossy().into_owned())
            .collect()
    }

    fn env(pairs: &[(&str, &str)]) -> Vec<(String, Zeroizing<String>)> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), Zeroizing::new((*v).to_owned())))
            .collect()
    }

    #[tokio::test]
    async fn runs_for_every_assertion_with_only_allowed_environment() {
        let dir = tempfile::tempdir().unwrap();
        let counter = dir.path().join("assertion count");
        // CARGO_MANIFEST_DIR is set for the test process; the command must not see it.
        let argv = script_with_args(
            dir.path(),
            "n=$(($(cat \"$1\" 2>/dev/null || echo 0) + 1)); echo $n > \"$1\"\n\
             printf 'n%s.%s.%s\\n' \"$n\" \"${GIVEN:-missing}\" \"${CARGO_MANIFEST_DIR:+leaked}x\"",
            &[&counter],
        );
        let given = env(&[("GIVEN", "yes")]);
        let first = run_assertion_command(&argv, &given, MAX_BYTES)
            .await
            .unwrap();
        let second = run_assertion_command(&argv, &given, MAX_BYTES)
            .await
            .unwrap();
        assert_eq!(first.as_str(), "n1.yes.x");
        assert_eq!(second.as_str(), "n2.yes.x");
    }

    #[tokio::test]
    async fn command_may_finish_while_a_helper_holds_stdout_open() {
        let dir = tempfile::tempdir().unwrap();
        let argv = script(dir.path(), "sleep 60 &\nprintf h.p.s");
        let assertion = run_assertion_command(&argv, &[], MAX_BYTES).await.unwrap();
        assert_eq!(assertion.as_str(), "h.p.s");
    }

    #[tokio::test]
    async fn command_may_finish_after_closing_stdout() {
        let dir = tempfile::tempdir().unwrap();
        let marker = dir.path().join("cleanup complete");
        let argv = script_with_args(
            dir.path(),
            "printf h.p.s\nexec 1>&-\nsleep 1\ntouch \"$1\"",
            &[&marker],
        );
        assert_eq!(
            run_assertion_command(&argv, &[], MAX_BYTES)
                .await
                .unwrap()
                .as_str(),
            "h.p.s"
        );
        assert!(
            marker.exists(),
            "cleanup after closing stdout was interrupted"
        );
    }

    #[tokio::test]
    async fn failures_are_reported_without_output() {
        let dir = tempfile::tempdir().unwrap();
        let cases = [
            (
                "echo secret.token.value; exit 3",
                "workload token command exited with status 3",
            ),
            ("echo not-a-jwt", "invalid workload assertion"),
            ("printf ''", "invalid workload assertion"),
        ];
        for (body, expected) in cases {
            let argv = script(dir.path(), body);
            let error = run_assertion_command(&argv, &[], MAX_BYTES)
                .await
                .err()
                .unwrap();
            assert_eq!(error, expected);
        }
        let argv = script(
            dir.path(),
            &format!("head -c {} /dev/zero | tr '\\0' a", MAX_BYTES + 1),
        );
        assert_eq!(
            run_assertion_command(&argv, &[], MAX_BYTES)
                .await
                .err()
                .unwrap(),
            "workload assertion exceeds size limit"
        );
        let missing = vec![dir.path().join("absent").to_string_lossy().into_owned()];
        assert_eq!(
            run_assertion_command(&missing, &[], MAX_BYTES)
                .await
                .err()
                .unwrap(),
            "could not start workload token command"
        );
    }

    #[tokio::test]
    async fn timeout_stops_the_command_and_its_helpers() {
        let dir = tempfile::tempdir().unwrap();
        let marker = dir.path().join("helper-finished");
        let argv = script_with_args(
            dir.path(),
            "(sleep 12; touch \"$1\") &\nsleep 30",
            &[&marker],
        );
        assert_eq!(
            run_assertion_command(&argv, &[], MAX_BYTES)
                .await
                .err()
                .unwrap(),
            "workload token command timed out"
        );
        // The helper would finish two seconds after the timeout if it survived.
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert!(!marker.exists(), "helper outlived the timeout");
    }

    #[tokio::test]
    async fn cancellation_stops_the_command_and_its_helpers() {
        let dir = tempfile::tempdir().unwrap();
        let started = dir.path().join("started");
        let marker = dir.path().join("helper-finished");
        let argv = script_with_args(
            dir.path(),
            "(sleep 2; touch \"$2\") &\ntouch \"$1\"\nsleep 30",
            &[&started, &marker],
        );
        let mut task =
            tokio::spawn(async move { run_assertion_command(&argv, &[], MAX_BYTES).await });
        let ready = tokio::time::timeout(Duration::from_secs(10), async {
            while !started.exists() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        });
        tokio::select! {
            result = ready => {
                if result.is_err() {
                    task.abort();
                    panic!("token command never signalled readiness");
                }
            }
            result = &mut task => panic!("token command finished before readiness: {result:?}"),
        }
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        // The helper would finish two seconds after starting if it survived.
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert!(!marker.exists(), "helper outlived cancellation");
    }

    #[tokio::test]
    async fn helpers_are_stopped_when_the_command_fails() {
        let dir = tempfile::tempdir().unwrap();
        let marker = dir.path().join("helper-finished");
        // The helper drops the stdout pipe, so Kit sees EOF while it keeps running.
        let argv = script_with_args(
            dir.path(),
            "(exec >/dev/null; sleep 2; touch \"$1\") &\nexit 3",
            &[&marker],
        );
        assert_eq!(
            run_assertion_command(&argv, &[], MAX_BYTES)
                .await
                .err()
                .unwrap(),
            "workload token command exited with status 3"
        );
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert!(!marker.exists(), "helper outlived the failed command");
    }
}

#[test]
fn children_receive_captured_names_and_values() {
    let captured = vec![
        ("A_URL".to_owned(), Zeroizing::new("https://a".to_owned())),
        ("WorkloadSecret".to_owned(), Zeroizing::new("s".to_owned())),
    ];
    assert_eq!(
        child_env_from(&captured),
        [
            ("A_URL".to_owned(), "https://a".to_owned()),
            ("WorkloadSecret".to_owned(), "s".to_owned()),
            (COMMAND_ENV.to_owned(), "A_URL,WorkloadSecret".to_owned()),
        ]
    );
    assert!(child_env_from(&[]).is_empty());
}

/// Startup capture mutates the process environment, so it runs in a fresh
/// copy of this test binary.
#[cfg(unix)]
#[test]
fn startup_capture_hides_variables_from_children_but_not_token_commands() {
    const CHILD: &str = "KIT_WORKLOAD_CAPTURE_TEST_CHILD";
    if std::env::var_os(CHILD).is_some() {
        // SAFETY: this child process runs only this test, before any thread uses the environment.
        unsafe { capture_command_env() }.unwrap();
        let inherited = std::process::Command::new("/bin/sh")
            .args([
                "-c",
                "printf %s \"${WorkloadSecret:-absent},${KIT_WORKLOAD_ENV:-absent}\"",
            ])
            .output()
            .unwrap();
        assert_eq!(
            String::from_utf8(inherited.stdout).unwrap(),
            "absent,absent"
        );
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let mint = dir.path().join("mint");
        std::fs::write(&mint, "#!/bin/sh\nprintf 'h.%s.s' \"$WorkloadSecret\"\n").unwrap();
        std::fs::set_permissions(
            &mint,
            <std::fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(0o700),
        )
        .unwrap();
        let argv = vec![mint.to_string_lossy().into_owned()];
        let assertion = runtime
            .block_on(run_assertion_command(&argv, captured_env(), MAX_BYTES))
            .unwrap();
        assert_eq!(assertion.as_str(), "h.secret.s");
        return;
    }
    let run = |list: &str| {
        std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "workload_auth::tests::startup_capture_hides_variables_from_children_but_not_token_commands",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .env("WorkloadSecret", "secret")
            .env(COMMAND_ENV, list)
            .output()
            .unwrap()
    };
    let captured = run(" WorkloadSecret ,");
    assert!(
        captured.status.success(),
        "{}",
        String::from_utf8_lossy(&captured.stdout)
    );
    // An invalid name fails startup instead of leaving the secret visible.
    assert!(!run("WorkloadSecret,BAD-NAME").status.success());
    use crate::tools::mcp::{MCP_WORKSPACE_EXCLUSIONS, McpSourceRestrictions};
    for key in [
        McpSourceRestrictions::CONFIGURED,
        McpSourceRestrictions::EXPLICIT,
        MCP_WORKSPACE_EXCLUSIONS,
    ] {
        let output = run(&format!("WorkloadSecret,{key}"));
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains("reserved MCP variable name"));
    }
    let indexed = run(&format!("WorkloadSecret,{MCP_WORKSPACE_EXCLUSIONS}_0"));
    assert!(!indexed.status.success());
    assert!(String::from_utf8_lossy(&indexed.stderr).contains("reserved MCP variable name"));
}
