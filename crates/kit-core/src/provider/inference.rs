//! Instance-scoped inference authentication without ambient credential fallback.
use agentkit_http::{Authentication, AuthenticationAttempt, AuthenticationProvider, HttpError};
use agentkit_loop::{
    LoopError, ProviderClassification, ProviderFailure, ProviderFailureReason, UpstreamErrorKind,
};
use async_trait::async_trait;
use futures_util::StreamExt;
use serde::Deserialize;
use std::{collections::BTreeMap, sync::Arc};

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub endpoint: String,
    /// Workload identity exchange, for `openrouter` and `speakeasy`.
    #[serde(default)]
    pub workload: Option<crate::workload_auth::Config>,
    /// A program, with its arguments, that prints a bearer token for the
    /// endpoint, for `openai-subscription` through a proxy that holds the
    /// ChatGPT accounts. It is run without a shell.
    #[serde(default, rename = "tokenCommand")]
    pub token_command: Option<Vec<String>>,
}
impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InferenceConfig").finish_non_exhaustive()
    }
}
#[derive(Clone, Default)]
pub(crate) struct Instances(Arc<BTreeMap<String, Instance>>);
#[derive(Clone)]
pub(crate) struct Instance {
    pub endpoint: String,
    pub authentication: Authentication,
}
impl Instances {
    pub(crate) fn new(configs: BTreeMap<String, Config>) -> Result<Self, String> {
        let mut instances = BTreeMap::new();
        for (name, config) in configs {
            let url =
                url::Url::parse(&config.endpoint).map_err(|_| "invalid inference endpoint")?;
            if url.scheme() != "https"
                || url.host_str().is_none()
                || !url.username().is_empty()
                || url.password().is_some()
                || url.fragment().is_some()
                || url.query().is_some()
            {
                return Err(
                    "inference endpoint must be HTTPS without credentials, query or fragment"
                        .into(),
                );
            }
            let (endpoint, authentication) =
                match (name.as_str(), config.workload, config.token_command) {
                    ("openrouter" | "speakeasy", Some(workload), None) => {
                        let session = Arc::new(crate::workload_auth::Session::new(workload)?);
                        (
                            config.endpoint,
                            Authentication::new(WorkloadAuthentication(session)),
                        )
                    }
                    ("openai-subscription", None, Some(command)) => {
                        if !url.path().ends_with("/responses") {
                            return Err(
                                "openai-subscription inference endpoint must end in /responses"
                                    .into(),
                            );
                        }
                        // The parsed form: parsing drops stray whitespace that
                        // the raw string would carry into the sibling URLs.
                        (
                            url.to_string(),
                            Authentication::new(CommandAuthentication::new(command)?),
                        )
                    }
                    ("openrouter" | "speakeasy", ..) => {
                        return Err("workload inference requires a workload exchange".into());
                    }
                    ("openai-subscription", ..) => {
                        return Err(
                            "openai-subscription inference requires a tokenCommand and no workload"
                                .into(),
                        );
                    }
                    _ => {
                        return Err(
                            "configured inference requires a supported completion provider".into(),
                        );
                    }
                };
            instances.insert(
                name,
                Instance {
                    endpoint,
                    authentication,
                },
            );
        }
        Ok(Self(Arc::new(instances)))
    }
    pub(crate) fn get(&self, provider: super::ProviderKind) -> Option<&Instance> {
        self.0.get(provider.as_str())
    }
}
struct WorkloadAuthentication(Arc<crate::workload_auth::Session>);
#[async_trait]
impl AuthenticationProvider for WorkloadAuthentication {
    async fn authenticate(
        &self,
        previous: Option<&AuthenticationAttempt>,
    ) -> Result<AuthenticationAttempt, HttpError> {
        // Only the transport may renew a refused grant, after invalidating
        // the acquisition used for that specific send.
        if previous.is_some() {
            return Err(HttpError::Other(
                "workload inference authentication refused; request not replayed".into(),
            ));
        }
        let token = self.0.acquisition().await.map_err(|error| {
            let _ = REQUEST.try_with(|state| {
                state.borrow_mut().failure = Some(LoopError::Provider(error.clone()))
            });
            HttpError::Other(error)
        })?;
        let _ = REQUEST.try_with(|state| {
            state.borrow_mut().acquisition = Some((self.0.clone(), token.clone()));
        });
        Authentication::bearer(token.token())
            .authenticate(None)
            .await
    }
}

/// How long a token from a command is reused. Kept below the 30 seconds of
/// validity token helpers such as `agent-machinery auth token` guarantee,
/// so a reused token never expires in flight; a refusal runs the command
/// again sooner.
const COMMAND_TOKEN_REUSE: std::time::Duration = std::time::Duration::from_secs(20);
const COMMAND_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
const MAX_COMMAND_OUTPUT: usize = 16 * 1024;

type CommandToken = Arc<zeroize::Zeroizing<String>>;
type CommandRun = futures_util::future::Shared<
    futures_util::future::BoxFuture<'static, Result<CommandToken, String>>,
>;

/// A bearer token printed by a local program, such as a proxy's CLI. The
/// program owns sign-in and refresh; Kit only asks it for the current token.
struct CommandAuthentication {
    argv: Arc<[String]>,
    state: Arc<std::sync::Mutex<CommandState>>,
}

#[derive(Default)]
struct CommandState {
    cached: Option<(CommandToken, tokio::time::Instant)>,
    /// The one run in flight. Callers share it, and it outlives them: a
    /// caller that stops waiting does not cancel the command, whose token
    /// is cached for the next request.
    running: Option<CommandRun>,
}

impl CommandAuthentication {
    fn new(argv: Vec<String>) -> Result<Self, String> {
        if argv.is_empty()
            || argv[0].trim().is_empty()
            || argv.len() > 64
            || argv
                .iter()
                .any(|arg| arg.len() > 4096 || arg.contains('\0'))
        {
            return Err("tokenCommand must name a program and at most 63 arguments".into());
        }
        Ok(Self {
            argv: argv.into(),
            state: Default::default(),
        })
    }

    fn start(&self) -> CommandRun {
        let argv = Arc::clone(&self.argv);
        let state = Arc::clone(&self.state);
        let task = tokio::spawn(async move {
            let result = run_command(&argv).await.map(Arc::new);
            let mut state = state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.running = None;
            if let Ok(token) = &result {
                state.cached = Some((Arc::clone(token), tokio::time::Instant::now()));
            }
            result
        });
        futures_util::FutureExt::shared(futures_util::FutureExt::boxed(async move {
            task.await
                .unwrap_or_else(|_| Err("inference token command was interrupted".into()))
        }))
    }
}

async fn run_command(argv: &[String]) -> Result<zeroize::Zeroizing<String>, String> {
    let program = &argv[0];
    let failed = |why: &str| {
        format!("inference token command `{program}` {why}; run it in a terminal to see why")
    };
    let mut command = tokio::process::Command::new(program);
    command
        .args(&argv[1..])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        // A terminal client owns the screen; the command's messages would garble it.
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true);
    // Its own process group, so a timeout also ends programs it started
    // that still hold its output open.
    crate::process_tree::isolate_tokio_process_tree(&mut command);
    let mut child = command
        .spawn()
        .map_err(|_| failed("could not be started"))?;
    let pid = child.id().ok_or_else(|| failed("could not be started"))?;
    // Declared after the child, so it drops first, while the leader is
    // still unreaped and its PID still names this group.
    let mut guard = crate::process_tree::ProcessTreeGuard::new(pid);
    let mut output = child
        .stdout
        .take()
        .ok_or_else(|| failed("could not be started"))?;
    // Sized for the limit up front so the buffer never reallocates and
    // leaves an unzeroized copy of the token behind.
    let mut stdout = zeroize::Zeroizing::new(Vec::with_capacity(MAX_COMMAND_OUTPUT + 1));
    // One deadline covers reading and exit. Reading stops one byte past
    // the limit, so a noisy command cannot grow Kit's memory.
    let outcome = tokio::time::timeout(COMMAND_TIMEOUT, async {
        tokio::io::AsyncReadExt::read_to_end(
            &mut tokio::io::AsyncReadExt::take(&mut output, MAX_COMMAND_OUTPUT as u64 + 1),
            &mut stdout,
        )
        .await
        .map_err(|_| failed("failed"))?;
        if stdout.len() > MAX_COMMAND_OUTPUT {
            return Err(failed("printed more than a token"));
        }
        let status = child.wait().await.map_err(|_| failed("failed"))?;
        guard.disarm();
        Ok(status)
    })
    .await;
    let status = match outcome {
        Ok(Ok(status)) => status,
        Ok(Err(error)) => {
            crate::process_tree::terminate_tokio_process_tree(&mut child, pid).await;
            guard.disarm();
            return Err(error);
        }
        Err(_) => {
            crate::process_tree::terminate_tokio_process_tree(&mut child, pid).await;
            guard.disarm();
            return Err(failed("timed out"));
        }
    };
    if !status.success() {
        return Err(failed("failed"));
    }
    let token = std::str::from_utf8(&stdout)
        .map(str::trim)
        .map_err(|_| failed("printed something other than a token"))?;
    if token.is_empty() || !token.bytes().all(|byte| byte.is_ascii_graphic()) {
        return Err(failed("printed something other than a token"));
    }
    Ok(zeroize::Zeroizing::new(token.to_owned()))
}

#[async_trait]
impl AuthenticationProvider for CommandAuthentication {
    async fn authenticate(
        &self,
        previous: Option<&AuthenticationAttempt>,
    ) -> Result<AuthenticationAttempt, HttpError> {
        let run = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let fresh = state
                .cached
                .as_ref()
                .filter(|(_, at)| at.elapsed() < COMMAND_TOKEN_REUSE)
                .map(|(token, _)| Arc::clone(token));
            // A refusal asks the command again: the proxy refuses before any
            // provider sees the request, so nothing billed is replayed. A
            // refusal of an older token reuses the replacement another
            // request already fetched.
            match (previous, fresh) {
                (None, Some(token)) => Ok(token),
                (Some(refused), Some(token)) if !sent(refused, &token) => Ok(token),
                _ => {
                    // Forget the refused token first, so a failed refresh
                    // cannot leave it cached for the next request.
                    state.cached = None;
                    Err(state.running.get_or_insert_with(|| self.start()).clone())
                }
            }
        };
        let token = match run {
            Ok(token) => token,
            Err(run) => run.await.map_err(HttpError::Other)?,
        };
        Authentication::bearer(token.as_str())
            .authenticate(None)
            .await
    }
}

/// Whether `attempt` carried `token`.
fn sent(attempt: &AuthenticationAttempt, token: &str) -> bool {
    let bearer = zeroize::Zeroizing::new(format!("Bearer {token}"));
    attempt
        .headers()
        .get(reqwest::header::AUTHORIZATION)
        .is_some_and(|value| value.as_bytes() == bearer.as_bytes())
}

pub(super) fn workload_client(
    client: reqwest::Client,
    budget: crate::request_budget::RequestBudget,
) -> agentkit_http::Http {
    // All workload providers use the Completions wire format.
    super::status_retry::with_budget(
        Transport { client, budget },
        super::ProviderKind::Speakeasy,
        budget,
    )
}

/// Never surface remote refusal bodies or credential-bearing transport details.
struct Transport {
    client: reqwest::Client,
    budget: crate::request_budget::RequestBudget,
}
#[async_trait]
impl agentkit_http::HttpClient for Transport {
    async fn execute(
        &self,
        mut request: agentkit_http::HttpRequest,
    ) -> Result<agentkit_http::HttpResponse, HttpError> {
        // AgentKit caches the first attempt, even across stream reopens. On
        // subsequent sends consult the session cache again, without acquiring
        // an uncached grant twice on the first send.
        let retry = REQUEST
            .try_with(|state| {
                let mut state = state.borrow_mut();
                if !state.sent {
                    state.sent = true;
                    return None;
                }
                state
                    .acquisition
                    .as_ref()
                    .map(|(session, _)| session.clone())
            })
            .ok()
            .flatten();
        if let Some(session) = retry {
            let attempt = WorkloadAuthentication(session).authenticate(None).await?;
            request.headers.extend(attempt.headers().clone());
        }
        let response = agentkit_http::HttpClient::execute(&self.client, request)
            .await
            .map_err(|error| {
                let message = "workload inference transport failed";
                if error.is_retryable_transport() {
                    HttpError::Request(message.into())
                } else {
                    HttpError::Other(message.into())
                }
            })?;
        let status = response.status();
        if status.is_success() {
            return Ok(response);
        }
        // A 403 can reject this prompt rather than the shared grant. Only
        // evict on a credential refusal; the retry policy still owns the send.
        if status == reqwest::StatusCode::UNAUTHORIZED
            || (status == reqwest::StatusCode::FORBIDDEN
                && response
                    .headers()
                    .get_all(reqwest::header::WWW_AUTHENTICATE)
                    .iter()
                    .filter_map(|value| value.to_str().ok())
                    .any(invalid_bearer_token))
        {
            let rejected = REQUEST
                .try_with(|state| state.borrow().acquisition.clone())
                .ok()
                .flatten();
            if let Some((session, acquisition)) = rejected {
                session.invalidate_acquisition(&acquisition).await;
            }
        }
        if self.budget.resilience().is_unbounded() {
            // The outer status policy or Completions will drop this body.
            return Ok(response);
        }
        if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
            return rate_limit(response).await;
        }
        if agentkit_http::is_retryable_status(status) {
            return Ok(response);
        }
        Err(HttpError::Other(format!(
            "workload inference refused (HTTP {})",
            status.as_u16()
        )))
    }
}

// RFC 6750: only invalid_token calls for a new token. Split outside
// quoted strings so a description cannot be mistaken for another parameter.
fn invalid_bearer_token(header: &str) -> bool {
    let mut bearer = false;
    let mut quoted = false;
    let mut escaped = false;
    for field in header.split(|ch| {
        match ch {
            _ if escaped => escaped = false,
            '\\' if quoted => escaped = true,
            '"' => quoted = !quoted,
            ',' if !quoted => return true,
            _ => {}
        }
        false
    }) {
        let field = field.trim();
        let end = field.find([' ', '\t', '=']).unwrap_or(field.len());
        let rest = field[end..].trim_start();
        let param = if rest.starts_with('=') {
            field
        } else {
            bearer = field[..end].eq_ignore_ascii_case("Bearer");
            rest
        };
        if bearer
            && let Some((name, value)) = param.split_once('=')
            && name.trim_end().eq_ignore_ascii_case("error")
        {
            return matches!(value.trim(), "invalid_token" | "\"invalid_token\"");
        }
    }
    false
}

// Under a finite deadline, classify quota refusals locally: AgentKit doesn't
// inspect 429 bodies for this policy. Never expose the original error body.
async fn rate_limit(
    response: agentkit_http::HttpResponse,
) -> Result<agentkit_http::HttpResponse, HttpError> {
    let status = response.status();
    let headers = response.headers().clone();
    let url = response.url().to_owned();
    let read = async move {
        let mut body = response.bytes_stream();
        let mut bytes = Vec::new();
        while let Some(chunk) = body.next().await {
            let chunk = chunk.ok()?;
            if bytes.len().saturating_add(chunk.len()) > 64 * 1024 {
                return None;
            }
            bytes.extend_from_slice(&chunk);
        }
        serde_json::from_slice::<serde_json::Value>(&bytes).ok()
    };
    let value = tokio::time::timeout(std::time::Duration::from_secs(2), read)
        .await
        .ok()
        .flatten()
        .unwrap_or_default();
    let outer = classify_rate_limit(&value);
    let raw = value.pointer("/error/metadata/raw");
    let nested = raw
        .and_then(|v| v.as_str())
        .and_then(|s| serde_json::from_str(s).ok());
    let inner = nested.as_ref().or(raw).map(classify_rate_limit);
    for upstream in [Some(outer), inner].into_iter().flatten() {
        if [upstream.code, upstream.error_type]
            .into_iter()
            .any(permanent)
        {
            let reason = ProviderFailureReason::HttpStatus;
            let failure = ProviderFailure {
                route: Default::default(),
                reason,
                last_attempt_reason: Some(reason),
                upstream,
                accounting: Default::default(),
            };
            let _ = REQUEST.try_with(|state| {
                state.borrow_mut().failure = Some(LoopError::ProviderFailure(Box::new(failure)))
            });
            return Err(HttpError::Other(
                "workload inference refused (HTTP 429)".into(),
            ));
        }
    }
    let source = inner.unwrap_or(outer);
    let body = serde_json::to_vec(&std::collections::BTreeMap::from([
        ("code", source.code),
        ("type", source.error_type),
    ]))
    .map_err(|_| HttpError::Other("could not encode workload throttling response".into()))?;
    Ok(agentkit_http::HttpResponse::new(
        status,
        headers,
        url,
        Box::pin(futures_util::stream::once(async move { Ok(body.into()) })),
    ))
}

fn classify_rate_limit(value: &serde_json::Value) -> ProviderClassification {
    let error = value.get("error").unwrap_or(value);
    let kind = |field: &str| match error.get(field) {
        Some(value) if value == "invalid_key" => UpstreamErrorKind::InvalidApiKey,
        Some(value @ serde_json::Value::String(_)) => {
            serde_json::from_value(value.clone()).unwrap_or_default()
        }
        _ => UpstreamErrorKind::Unknown,
    };
    ProviderClassification {
        code: kind("code"),
        error_type: kind("type"),
        http_status: Some(429),
    }
}

fn permanent(kind: UpstreamErrorKind) -> bool {
    use UpstreamErrorKind as Kind;
    !matches!(
        kind,
        Kind::Unknown
            | Kind::RateLimitExceeded
            | Kind::RateLimitError
            | Kind::TemporarilyUnavailable
            | Kind::ServerIsOverloaded
            | Kind::ServiceUnavailableError
            | Kind::ServerError
    )
}

// Keep the actual acquisition in scope across begin_turn and next_event so a
// refusal invalidates only the grant used by the most recent send.
#[derive(Default)]
pub(super) struct RequestState {
    acquisition: Option<(
        Arc<crate::workload_auth::Session>,
        crate::workload_auth::Acquisition,
    )>,
    sent: bool,
    failure: Option<LoopError>,
}
tokio::task_local! {
    static REQUEST: std::cell::RefCell<RequestState>;
}

pub(super) fn record_context_overflow() {
    let _ = REQUEST.try_with(|state| {
        state.borrow_mut().failure = Some(LoopError::ProviderFailure(Box::new(ProviderFailure {
            route: Default::default(),
            reason: ProviderFailureReason::InvalidRequest,
            last_attempt_reason: Some(ProviderFailureReason::HttpStatus),
            upstream: ProviderClassification {
                code: UpstreamErrorKind::ContextLengthExceeded,
                http_status: Some(400),
                ..Default::default()
            },
            accounting: Default::default(),
        })));
    });
}

impl RequestState {
    pub(super) async fn run<T>(
        &mut self,
        future: impl std::future::Future<Output = Result<T, agentkit_loop::LoopError>>,
    ) -> Result<T, agentkit_loop::LoopError> {
        let state = Self {
            acquisition: self.acquisition.clone(),
            sent: self.sent,
            failure: None,
        };
        REQUEST
            .scope(state.into(), async {
                let result = future.await;
                *self = REQUEST.with(|state| state.take());
                result.map_err(|error| {
                    self.failure
                        .take()
                        .unwrap_or_else(|| redact_response_error(error))
                })
            })
            .await
    }
}

// HTTP-200 error frames and malformed nonstream responses can echo credentials.
// Typed failures are already sanitized upstream; raw provider errors are not.
fn redact_response_error(error: agentkit_loop::LoopError) -> agentkit_loop::LoopError {
    match error {
        agentkit_loop::LoopError::Provider(_) => {
            agentkit_loop::LoopError::Provider("workload inference response failed".into())
        }
        other => other,
    }
}

#[cfg(test)]
pub(crate) mod test_support {
    pub(crate) fn subscription_proxy(endpoint: String) -> super::Instances {
        let instance = super::Instance {
            endpoint,
            authentication: agentkit_http::Authentication::bearer("test-token"),
        };
        super::Instances(std::sync::Arc::new(std::collections::BTreeMap::from([(
            "openai-subscription".into(),
            instance,
        )])))
    }

    pub(crate) fn authentication(
        config: crate::workload_auth::Config,
        client: reqwest::Client,
    ) -> Result<agentkit_http::Authentication, String> {
        Ok(agentkit_http::Authentication::new(
            super::WorkloadAuthentication(std::sync::Arc::new(
                crate::workload_auth::test_support::session(config, client)?,
            )),
        ))
    }
}

#[cfg(all(test, unix))]
mod tests {
    #![allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::disallowed_methods,
        clippy::disallowed_macros
    )]
    use super::*;

    fn command(script: &str) -> CommandAuthentication {
        CommandAuthentication::new(vec!["sh".into(), "-c".into(), script.into()]).unwrap()
    }

    fn runs(log: &std::path::Path) -> usize {
        std::fs::read_to_string(log)
            .unwrap_or_default()
            .lines()
            .count()
    }

    #[tokio::test]
    async fn command_tokens_are_reused_briefly_and_refreshed_on_refusal() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("runs");
        let auth = command(&format!(
            "echo run >> '{}'; printf ' proxy-token\\n'",
            log.display()
        ));
        let first = auth.authenticate(None).await.unwrap();
        assert_eq!(first.headers()["authorization"], "Bearer proxy-token");
        auth.authenticate(None).await.unwrap();
        assert_eq!(runs(&log), 1, "a fresh token is reused");
        auth.authenticate(Some(&first)).await.unwrap();
        assert_eq!(runs(&log), 2, "a refusal asks the command again");
    }

    #[tokio::test]
    async fn a_failed_refresh_forgets_the_refused_token() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("runs");
        // Prints `refused`, then fails, then prints `fresh`.
        let auth = command(&format!(
            "echo run >> '{log}'; case $(wc -l < '{log}') in *1) echo refused;; *2) exit 1;; *) echo fresh;; esac",
            log = log.display()
        ));
        let refused = auth.authenticate(None).await.unwrap();
        assert!(auth.authenticate(Some(&refused)).await.is_err());
        let next = auth.authenticate(None).await.unwrap();
        assert_eq!(next.headers()["authorization"], "Bearer fresh");
    }

    #[tokio::test]
    async fn a_late_refusal_reuses_the_replacement_token() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("runs");
        let auth = command(&format!(
            "echo run >> '{log}'; echo token-$(wc -l < '{log}' | tr -d ' ')",
            log = log.display()
        ));
        let first = auth.authenticate(None).await.unwrap();
        let replacement = auth.authenticate(Some(&first)).await.unwrap();
        assert_eq!(replacement.headers()["authorization"], "Bearer token-2");
        // Another request refused with the first token arrives late.
        let late = auth.authenticate(Some(&first)).await.unwrap();
        assert_eq!(late.headers()["authorization"], "Bearer token-2");
        assert_eq!(runs(&log), 2);
    }

    #[tokio::test]
    async fn a_caller_that_stops_waiting_does_not_cancel_the_command() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("runs");
        let gate = dir.path().join("gate");
        // The command cannot finish until the test opens the gate.
        let auth = command(&format!(
            "echo run >> '{log}'; while [ ! -e '{gate}' ]; do sleep 0.01; done; echo slow-token",
            log = log.display(),
            gate = gate.display()
        ));
        // Two callers give up while the command is held.
        for _ in 0..2 {
            assert!(
                tokio::time::timeout(
                    std::time::Duration::from_millis(50),
                    auth.authenticate(None)
                )
                .await
                .is_err()
            );
        }
        std::fs::write(&gate, b"").unwrap();
        // The one shared run finishes and serves the next caller.
        let attempt = tokio::time::timeout(COMMAND_TIMEOUT, auth.authenticate(None))
            .await
            .expect("the shared command run did not finish")
            .unwrap();
        assert_eq!(attempt.headers()["authorization"], "Bearer slow-token");
        assert_eq!(runs(&log), 1);
    }

    /// A named pipe whose reading end reports end of file once every
    /// writer has exited, whether or not anything has reaped them yet.
    fn held_pipe(dir: &std::path::Path) -> (std::path::PathBuf, std::fs::File) {
        use std::os::unix::fs::OpenOptionsExt as _;
        let fifo = dir.join("held");
        let path = std::ffi::CString::new(fifo.as_os_str().as_encoded_bytes()).unwrap();
        // SAFETY: a valid NUL-terminated path.
        assert_eq!(unsafe { libc::mkfifo(path.as_ptr(), 0o600) }, 0);
        // Opened first, without blocking, so a writer's open does not wait.
        let reader = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(&fifo)
            .unwrap();
        (fifo, reader)
    }

    fn wait_for_writers_to_exit(mut reader: std::fs::File) {
        use std::io::Read as _;
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        let mut buffer = [0; 64];
        loop {
            match reader.read(&mut buffer) {
                Ok(0) => return,
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {}
                Err(error) => panic!("{error}"),
            }
            assert!(
                std::time::Instant::now() < deadline,
                "a descendant still holds the pipe"
            );
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
    }

    #[test]
    fn shutdown_takes_a_running_command_and_its_programs_with_it() {
        let dir = tempfile::tempdir().unwrap();
        let (fifo, reader) = held_pipe(dir.path());
        let started = dir.path().join("started");
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let auth = command(&format!(
                "exec 3>'{}'; sleep 30 & touch '{}'; wait",
                fifo.display(),
                started.display()
            ));
            // The caller stops waiting; the shared run stays in flight.
            assert!(
                tokio::time::timeout(
                    std::time::Duration::from_millis(50),
                    auth.authenticate(None),
                )
                .await
                .is_err(),
                "the command finished before shutdown"
            );
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while !started.exists() {
                assert!(
                    std::time::Instant::now() < deadline,
                    "the command did not start"
                );
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        });
        // Shutting the runtime down drops the in-flight run.
        drop(runtime);
        wait_for_writers_to_exit(reader);
    }

    #[tokio::test]
    async fn a_failed_command_takes_the_programs_it_started_with_it() {
        let dir = tempfile::tempdir().unwrap();
        let (fifo, reader) = held_pipe(dir.path());
        // The wrapper opens the pipe, starts a long-lived program that
        // inherits it, then overflows the output limit.
        let error = command(&format!(
            "exec 3>'{}'; sleep 30 & yes token",
            fifo.display()
        ))
        .authenticate(None)
        .await
        .err()
        .unwrap()
        .to_string();
        assert!(error.contains("more than a token"), "{error}");
        tokio::task::spawn_blocking(move || wait_for_writers_to_exit(reader))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn endless_output_is_cut_off_at_the_limit() {
        // `yes` never stops on its own: reading must stop at the limit and
        // the command be ended, well within the command deadline.
        let started = std::time::Instant::now();
        let error = command("yes token")
            .authenticate(None)
            .await
            .err()
            .unwrap()
            .to_string();
        assert!(error.contains("more than a token"), "{error}");
        assert!(started.elapsed() < COMMAND_TIMEOUT / 2);
    }

    #[tokio::test]
    async fn command_failures_never_echo_output() {
        for script in [
            "printf leaked-secret; exit 3",
            "printf 'two words-secret'",
            "printf ''",
        ] {
            let error = command(script)
                .authenticate(None)
                .await
                .err()
                .unwrap()
                .to_string();
            assert!(error.contains("`sh`"), "{error}");
            assert!(!error.contains("secret"), "{error}");
        }
        assert!(CommandAuthentication::new(vec![" ".into()]).is_err());
    }
}
