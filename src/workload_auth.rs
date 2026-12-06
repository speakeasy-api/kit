//! Clientless RFC 7523 and RFC 8693 workload authentication. Assertions never enter credential storage.
use std::{
    collections::BTreeMap,
    path::PathBuf,
    process::Stdio,
    sync::{Arc, OnceLock},
    time::{Duration, SystemTime},
};

use serde::Deserialize;
use tokio::{io::AsyncReadExt, sync::Mutex};
use zeroize::Zeroizing;

const MAX_BYTES: usize = 8192;
const TIMEOUT: Duration = Duration::from_secs(15);
const COMMAND_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_COMMAND_ARGS: usize = 64;
const MAX_COMMAND_ARG_BYTES: usize = 4096;
/// Comma-separated names of environment variables that only workload token
/// commands may read. Kit captures and removes them at startup.
pub const COMMAND_ENV: &str = "KIT_WORKLOAD_ENV";
/// Ambient variables a token command keeps; everything else is cleared.
const COMMAND_BASE_ENV: &[&str] = &["PATH", "HOME", "TMPDIR", "LANG", "LC_ALL", "SSL_CERT_FILE"];

#[cfg(test)]
mod tests;

#[cfg(test)]
pub(crate) mod test_support {
    pub(crate) fn session(
        config: super::Config,
        client: reqwest::Client,
    ) -> Result<super::Session, String> {
        config.validate()?;
        Ok(super::Session {
            config,
            client,
            cached: tokio::sync::Mutex::new(None),
        })
    }
    /// Makes one fixture variable "captured" for this test process, as
    /// `KIT_WORKLOAD_ENV` would at startup, and returns its name.
    pub(crate) fn capture_fixture() -> &'static str {
        const NAME: &str = "KIT_WORKLOAD_TEST_FIXTURE";
        let _ = super::CAPTURED_ENV.set(vec![(
            NAME.to_owned(),
            zeroize::Zeroizing::new("fixture".to_owned()),
        )]);
        NAME
    }
    impl super::Session {
        pub async fn token(&self) -> Result<String, String> {
            self.acquisition()
                .await
                .map(|value| value.token().to_owned())
        }
    }
}

const ACCESS_TOKEN: &str = "urn:ietf:params:oauth:token-type:access_token";

#[derive(Clone, Copy, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum Grant {
    #[default]
    JwtBearer,
    TokenExchange,
}

#[derive(Clone, Copy, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum EndpointMode {
    #[default]
    Discovery,
    Explicit,
}

/// Trusted deployment configuration, not input supplied by an MCP server or model.
#[derive(Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Config {
    /// A deployment-projected assertion, reopened for every exchange.
    #[serde(default)]
    pub token_file: PathBuf,
    /// An executable and its arguments, run for every exchange. Its standard
    /// output is one fresh assertion. Exactly one source must be configured.
    #[serde(default)]
    pub token_command: Vec<String>,
    /// Whether `tokenCommand` receives the variables captured from
    /// `KIT_WORKLOAD_ENV`. Set only for operator configuration (the Kit config
    /// file and configured or command-line MCP files), never from JSON.
    #[serde(skip)]
    pub receives_captured_env: bool,
    #[serde(default)]
    pub expected_issuer: String,
    pub token_endpoint: String,
    #[serde(default)]
    pub resource: String,
    #[serde(default)]
    pub grant: Grant,
    #[serde(default)]
    pub endpoint_mode: EndpointMode,
    #[serde(default)]
    pub audience: Option<String>,
    #[serde(default)]
    pub scope: Option<String>,
    #[serde(default)]
    pub extensions: BTreeMap<String, String>,
}

impl Config {
    pub fn validate(&self) -> Result<(), String> {
        match (
            self.token_file.as_os_str().is_empty(),
            self.token_command.is_empty(),
        ) {
            (false, false) => {
                return Err("configure either workload tokenFile or tokenCommand, not both".into());
            }
            (true, true) => return Err("workload tokenFile or tokenCommand is required".into()),
            (false, true) if !self.token_file.is_absolute() => {
                return Err("workload tokenFile must be an absolute path".into());
            }
            (true, false)
                if !std::path::Path::new(&self.token_command[0]).is_absolute()
                    || self.token_command.len() > MAX_COMMAND_ARGS
                    || self
                        .token_command
                        .iter()
                        .any(|arg| arg.len() > MAX_COMMAND_ARG_BYTES || arg.contains('\0')) =>
            {
                return Err("workload tokenCommand must be an absolute executable path followed by at most 63 bounded arguments".into());
            }
            _ => {}
        }
        let endpoint = https_url(&self.token_endpoint)?;
        if self.endpoint_mode == EndpointMode::Discovery {
            let issuer = https_url(&self.expected_issuer)?;
            https_url(&self.resource)?;
            if issuer.query().is_some() || issuer.origin() != endpoint.origin() {
                return Err("workload token endpoint must share the expected issuer origin".into());
            }
        } else {
            if !self.expected_issuer.is_empty() || endpoint.query().is_some() {
                return Err("explicit workload endpoints cannot specify an issuer or query".into());
            }
            if !self.resource.is_empty() {
                if self.resource.chars().any(char::is_whitespace) {
                    return Err("invalid workload resource".into());
                }
                let resource = url::Url::parse(&self.resource)
                    .map_err(|_| "workload resource must be an absolute URI")?;
                if resource.fragment().is_some()
                    || !resource.username().is_empty()
                    || resource.password().is_some()
                {
                    return Err("invalid workload resource".into());
                }
            }
        }
        for value in self.audience.iter().chain(self.scope.iter()) {
            if value.is_empty() || value.len() > 2048 || value.chars().any(char::is_control) {
                return Err("invalid workload audience or scope".into());
            }
        }
        if self.scope.as_ref().is_some_and(|scope| {
            scope.split(' ').any(|part| {
                part.is_empty()
                    || !part.bytes().all(|c| {
                        c == 0x21 || (0x23..=0x5b).contains(&c) || (0x5d..=0x7e).contains(&c)
                    })
            })
        }) {
            return Err("invalid workload scope".into());
        }
        // Extensions are non-secret deployment parameters, never alternative credentials.
        const RESERVED: &[&str] = &[
            "grant_type",
            "assertion",
            "resource",
            "audience",
            "scope",
            "subject_token",
            "subject_token_type",
            "requested_token_type",
            "actor_token",
            "actor_token_type",
            "client_id",
            "client_secret",
            "client_assertion",
            "client_assertion_type",
            "refresh_token",
            "access_token",
            "token",
            "token_type",
            "username",
            "password",
            "authorization",
            "code",
            "redirect_uri",
            "code_verifier",
        ];
        if self.extensions.len() > 16
            || self.extensions.iter().any(|(key, value)| {
                key.is_empty()
                    || key.len() > 64
                    || !key
                        .bytes()
                        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
                    || RESERVED.contains(&key.as_str())
                    || value.is_empty()
                    || value.len() > 1024
                    || value.chars().any(char::is_control)
            })
        {
            return Err("invalid workload extension parameters".into());
        }
        Ok(())
    }
}

fn https_url(value: &str) -> Result<url::Url, String> {
    let url = url::Url::parse(value).map_err(|_| "invalid workload HTTPS URL")?;
    if url.scheme() != "https"
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err("workload URLs must be HTTPS without credentials or fragments".into());
    }
    Ok(url)
}

#[derive(Clone)]
pub struct Acquisition(Arc<Zeroizing<String>>);

impl Acquisition {
    pub fn token(&self) -> &str {
        self.0.as_str()
    }
}

struct Cached {
    value: Acquisition,
    acquired: SystemTime,
    refresh_at: SystemTime,
}

/// One resource and one credential source per cache. No refresh tokens or fallback.
pub struct Session {
    config: Config,
    client: reqwest::Client,
    cached: Mutex<Option<Cached>>,
}

impl Session {
    pub fn new(config: Config) -> Result<Self, String> {
        config.validate()?;
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .timeout(TIMEOUT)
            .connect_timeout(Duration::from_secs(5))
            .build()
            .map_err(|_| "could not create workload HTTP client")?;
        Ok(Self {
            config,
            client,
            cached: Mutex::new(None),
        })
    }

    pub async fn invalidate_acquisition(&self, rejected: &Acquisition) {
        let mut cached = self.cached.lock().await;
        if cached
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(&current.value.0, &rejected.0))
        {
            *cached = None;
        }
    }

    pub async fn acquisition(&self) -> Result<Acquisition, String> {
        // Serialize acquisition, not merely publication, to avoid consuming a
        // single-use assertion concurrently. Waiting and all I/O are bounded.
        tokio::time::timeout(TIMEOUT, self.acquire())
            .await
            .map_err(|_| "workload authentication timed out".to_string())?
    }

    async fn acquire(&self) -> Result<Acquisition, String> {
        let mut cached = self.cached.lock().await;
        let now = SystemTime::now();
        if let Some(token) = cached.as_ref()
            && now >= token.acquired
            && now < token.refresh_at
        {
            return Ok(token.value.clone());
        }
        *cached = None;
        if self.config.endpoint_mode == EndpointMode::Discovery {
            self.verify_issuer().await?;
        }
        let limit = if self.config.endpoint_mode == EndpointMode::Explicit {
            16384
        } else {
            MAX_BYTES
        };
        // A fresh assertion for every exchange: reopen projected files, which
        // rotate through symlinks, or run the command again.
        let assertion = if self.config.token_command.is_empty() {
            read_assertion_bounded(&self.config.token_file, limit).await?
        } else {
            let env = if self.config.receives_captured_env {
                captured_env()
            } else {
                &[]
            };
            run_assertion_command(&self.config.token_command, env, limit).await?
        };
        let mut form = Vec::new();
        match self.config.grant {
            Grant::JwtBearer => {
                form.push(("grant_type", "urn:ietf:params:oauth:grant-type:jwt-bearer"));
                form.push(("assertion", assertion.as_str()));
            }
            Grant::TokenExchange => {
                form.push((
                    "grant_type",
                    "urn:ietf:params:oauth:grant-type:token-exchange",
                ));
                form.push(("subject_token", assertion.as_str()));
                form.push(("subject_token_type", "urn:ietf:params:oauth:token-type:jwt"));
                form.push(("requested_token_type", ACCESS_TOKEN));
            }
        }
        if !self.config.resource.is_empty() {
            form.push(("resource", self.config.resource.as_str()));
        }
        if let Some(value) = &self.config.audience {
            form.push(("audience", value));
        }
        if let Some(value) = &self.config.scope {
            form.push(("scope", value));
        }
        form.extend(
            self.config
                .extensions
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str())),
        );
        let started = SystemTime::now();
        // Never automatically retry a POST: the server may already have consumed
        // this assertion's replay identifier, even if the response was lost.
        let response = self
            .client
            .post(&self.config.token_endpoint)
            .form(&form)
            .send()
            .await
            .map_err(|_| "workload token exchange failed")?;
        if !response.status().is_success() {
            return Err("workload token exchange refused".into());
        }
        let bytes = bounded_body(response).await?;
        let token: Token =
            serde_json::from_slice(&bytes).map_err(|_| "invalid workload token response")?;
        if !token.token_type.eq_ignore_ascii_case("bearer")
            || token.expires_in == Some(0)
            || (self.config.grant == Grant::JwtBearer && token.expires_in.is_none())
            || (self.config.grant == Grant::TokenExchange
                && token.issued_token_type.as_deref() != Some(ACCESS_TOKEN))
            || token.access_token.is_empty()
            || token.access_token.len() > MAX_BYTES
            || !token.access_token.bytes().all(|c| c.is_ascii_graphic())
        {
            return Err("invalid workload token response".into());
        }
        // Cap long issuer lifetimes; subtract a proportional margin for short ones.
        let Some(expires_in) = token.expires_in else {
            // RFC 8693 section 2.2.1 recommends, but does not require, expires_in.
            // Without a lifetime, return this acquisition without caching it.
            return Ok(Acquisition(Arc::new(Zeroizing::new(token.access_token))));
        };
        let lifetime = expires_in.min(86400);
        let usable = Duration::from_secs(lifetime)
            .saturating_sub(Duration::from_millis((lifetime * 100).min(30000)));
        let refresh_at = started
            .checked_add(usable)
            .ok_or("invalid workload token expiry")?;
        let completed = SystemTime::now();
        if completed < started || completed >= refresh_at {
            return Err("workload authentication expired during exchange".into());
        }
        let value = Acquisition(Arc::new(Zeroizing::new(token.access_token)));
        let result = value.clone();
        *cached = Some(Cached {
            value,
            acquired: started,
            refresh_at,
        });
        Ok(result)
    }

    async fn verify_issuer(&self) -> Result<(), String> {
        let issuer = https_url(&self.config.expected_issuer)?;
        let path = issuer.path().trim_end_matches('/');
        let metadata_url = format!(
            "{}/.well-known/oauth-authorization-server{}",
            issuer.origin().ascii_serialization(),
            path
        );
        // Discovery is safe to retry once; no assertion has been read or sent.
        let mut response = self
            .client
            .get(&metadata_url)
            .send()
            .await
            .map_err(|_| "workload issuer discovery failed")?;
        if response.status() == reqwest::StatusCode::SERVICE_UNAVAILABLE {
            tokio::time::sleep(Duration::from_millis(100)).await;
            response = self
                .client
                .get(&metadata_url)
                .send()
                .await
                .map_err(|_| "workload issuer discovery failed")?;
        }
        if !response.status().is_success() {
            return Err("workload issuer discovery refused".into());
        }
        let bytes = bounded_body(response).await?;
        let metadata: Metadata =
            serde_json::from_slice(&bytes).map_err(|_| "invalid workload issuer metadata")?;
        if metadata.issuer != self.config.expected_issuer
            || metadata.token_endpoint != self.config.token_endpoint
        {
            return Err(
                "workload issuer or token endpoint does not match trusted configuration".into(),
            );
        }
        Ok(())
    }
}

#[derive(Deserialize)]
struct Metadata {
    issuer: String,
    token_endpoint: String,
}
#[derive(Deserialize)]
struct Token {
    access_token: String,
    token_type: String,
    #[serde(default, deserialize_with = "optional_expiry")]
    expires_in: Option<u64>,
    issued_token_type: Option<String>,
}

fn optional_expiry<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<u64>, D::Error> {
    u64::deserialize(deserializer).map(Some)
}

async fn bounded_body(mut response: reqwest::Response) -> Result<Zeroizing<Vec<u8>>, String> {
    let mut bytes = Zeroizing::new(Vec::new());
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| "could not read workload response")?
    {
        if bytes.len().saturating_add(chunk.len()) > 65536 {
            return Err("workload response exceeds size limit".into());
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

#[cfg(test)]
async fn read_assertion(path: &std::path::Path) -> Result<Zeroizing<String>, String> {
    read_assertion_bounded(path, MAX_BYTES).await
}

async fn read_assertion_bounded(
    path: &std::path::Path,
    limit: usize,
) -> Result<Zeroizing<String>, String> {
    let mut options = tokio::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    options.custom_flags(libc::O_NONBLOCK);
    let file = options
        .open(path)
        .await
        .map_err(|_| "could not open workload token file")?;
    if !file
        .metadata()
        .await
        .map_err(|_| "could not inspect workload token file")?
        .is_file()
    {
        return Err("workload token must be a regular file".into());
    }
    let mut bytes = Zeroizing::new(Vec::new());
    file.take((limit + 1) as u64)
        .read_to_end(&mut bytes)
        .await
        .map_err(|_| "could not read workload token file")?;
    parse_assertion(&bytes, limit)
}

/// Captured once in `capture_command_env`; empty when Kit runs as a library.
static CAPTURED_ENV: OnceLock<Vec<(String, Zeroizing<String>)>> = OnceLock::new();

fn captured_env() -> &'static [(String, Zeroizing<String>)] {
    CAPTURED_ENV.get().map_or(&[], Vec::as_slice)
}

fn valid_env_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && !name.as_bytes()[0].is_ascii_digit()
        && name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
}

/// Moves the variables named by `KIT_WORKLOAD_ENV` out of the process
/// environment, so tools, MCP servers, hooks and other harnesses never inherit
/// them. Only operator-configured workload token commands and built-in Kit
/// children receive them. An invalid list is an error rather than a partial
/// capture that would leave a named secret in the tool environment.
///
/// # Safety
///
/// Call once, before any other thread starts: it removes environment
/// variables, which is unsound while another thread may read the environment.
pub unsafe fn capture_command_env() -> Result<(), String> {
    let mut captured = Vec::new();
    if let Some(list) = std::env::var_os(COMMAND_ENV) {
        let list = list
            .into_string()
            .map_err(|_| format!("{COMMAND_ENV} must be valid UTF-8"))?;
        let mut names = Vec::new();
        for name in list
            .split(',')
            .map(str::trim)
            .filter(|name| !name.is_empty())
        {
            if !valid_env_name(name) {
                return Err(format!(
                    "{COMMAND_ENV} contains invalid variable name {name:?}"
                ));
            }
            if crate::tools::mcp::is_mcp_handoff_env_key(name) {
                return Err(format!(
                    "{COMMAND_ENV} contains reserved MCP variable name {name:?}"
                ));
            }
            if !names.contains(&name) {
                names.push(name);
            }
        }
        for name in names {
            if let Some(value) = std::env::var_os(name) {
                let value = value
                    .into_string()
                    .map_err(|_| format!("{name} must be valid UTF-8"))?;
                captured.push((name.to_owned(), Zeroizing::new(value)));
            }
            // SAFETY: the caller guarantees no other thread is running.
            unsafe { std::env::remove_var(name) };
        }
        // SAFETY: as above.
        unsafe { std::env::remove_var(COMMAND_ENV) };
    }
    let _ = CAPTURED_ENV.set(captured);
    Ok(())
}

/// Variables a built-in Kit child needs to capture the same command
/// environment on its own startup. Never pass these to other harnesses.
pub fn child_command_env() -> Vec<(String, String)> {
    child_env_from(captured_env())
}

fn child_env_from(captured: &[(String, Zeroizing<String>)]) -> Vec<(String, String)> {
    if captured.is_empty() {
        return Vec::new();
    }
    let mut env: Vec<_> = captured
        .iter()
        .map(|(name, value)| (name.clone(), value.as_str().to_owned()))
        .collect();
    let names: Vec<_> = captured.iter().map(|(name, _)| name.as_str()).collect();
    env.push((COMMAND_ENV.to_owned(), names.join(",")));
    env
}

async fn run_assertion_command(
    argv: &[String],
    extra_env: &[(String, Zeroizing<String>)],
    limit: usize,
) -> Result<Zeroizing<String>, String> {
    let mut command = tokio::process::Command::new(&argv[0]);
    command
        .args(&argv[1..])
        .env_clear()
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    for name in COMMAND_BASE_ENV {
        if let Some(value) = std::env::var_os(name) {
            command.env(name, value);
        }
    }
    for (name, value) in extra_env {
        command.env(name, value.as_str());
    }
    // Its own process group, so a timeout also stops helpers it started.
    #[cfg(unix)]
    command.process_group(0);
    let mut child = command
        .spawn()
        .map_err(|_| "could not start workload token command")?;
    // Stops helpers the command started once its output is complete, on any
    // error, and if this future is dropped (caller cancellation or an outer
    // deadline) before the command is reaped.
    let mut group = ProcessGroup::new(&child);
    let Some(stdout) = child.stdout.take() else {
        return Err("could not start workload token command".into());
    };
    let mut bytes = Zeroizing::new(Vec::new());
    let outcome = tokio::time::timeout(COMMAND_TIMEOUT, async {
        let output = async {
            stdout
                .take((limit + 1) as u64)
                .read_to_end(&mut bytes)
                .await
                .map_err(|_| "could not read workload token command output")?;
            if bytes.len() > limit {
                return Err("workload assertion exceeds size limit");
            }
            Ok(())
        };
        // Observe the natural exit even if a helper still owns the stdout
        // pipe. Stop the group before reaping the leader, which pins its ID.
        #[cfg(unix)]
        futures_util::future::try_join(output, async {
            exited_unreaped(&child).await?;
            group.stop();
            Ok(())
        })
        .await?;
        #[cfg(not(unix))]
        output.await?;
        child
            .wait()
            .await
            .map_err(|_| "workload token command failed")
    })
    .await;
    let status = match outcome {
        Ok(Ok(status)) => status,
        Ok(Err(error)) => {
            group.stop();
            let _ = child.start_kill();
            return Err(error.into());
        }
        Err(_) => {
            group.stop();
            let _ = child.start_kill();
            return Err("workload token command timed out".into());
        }
    };
    if !status.success() {
        return Err(match status.code() {
            Some(code) => format!("workload token command exited with status {code}"),
            None => "workload token command was terminated".into(),
        });
    }
    parse_assertion(&bytes, limit)
}

/// Waits for the command to exit without reaping it, so its PID (and group ID)
/// cannot be reused until `wait` collects its status.
#[cfg(unix)]
async fn exited_unreaped(child: &tokio::process::Child) -> Result<(), &'static str> {
    let Some(pid) = child.id().and_then(|pid| libc::id_t::try_from(pid).ok()) else {
        return Ok(());
    };
    while !has_exited_unreaped(pid)? {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    Ok(())
}

#[cfg(unix)]
fn has_exited_unreaped(pid: libc::id_t) -> Result<bool, &'static str> {
    // SAFETY: zeroed siginfo_t is a valid output buffer for waitid.
    let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
    // SAFETY: queries this process's own child; WNOWAIT leaves it waitable.
    let result = unsafe {
        libc::waitid(
            libc::P_PID,
            pid,
            &mut info,
            libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
        )
    };
    if result == -1 {
        return Err("workload token command failed");
    }
    // SAFETY: waitid filled `info`; si_pid stays zero while the child runs.
    Ok(unsafe { info.si_pid() } != 0)
}

/// The process group of an unreaped token command. While the command has not
/// been reaped its PID, and so the group ID, cannot be reused.
struct ProcessGroup {
    #[cfg(unix)]
    id: Option<libc::pid_t>,
}

impl ProcessGroup {
    fn new(child: &tokio::process::Child) -> Self {
        #[cfg(not(unix))]
        let _ = child;
        Self {
            #[cfg(unix)]
            id: child.id().and_then(|pid| libc::pid_t::try_from(pid).ok()),
        }
    }

    /// Signals the group at most once, always before the leader is reaped.
    fn stop(&mut self) {
        #[cfg(unix)]
        if let Some(id) = self.id.take() {
            // SAFETY: signals only the group created for this unreaped child.
            unsafe { libc::killpg(id, libc::SIGKILL) };
        }
    }
}

impl Drop for ProcessGroup {
    fn drop(&mut self) {
        self.stop();
    }
}

fn parse_assertion(bytes: &[u8], limit: usize) -> Result<Zeroizing<String>, String> {
    if bytes.len() > limit {
        return Err("workload assertion exceeds size limit".into());
    }
    let value = std::str::from_utf8(bytes)
        .map_err(|_| "invalid workload assertion")?
        .trim_end_matches(['\r', '\n']);
    // Syntax only. Claims are never decoded or treated as authorization.
    let parts: Vec<_> = value.split('.').collect();
    if parts.len() != 3
        || parts.iter().any(|p| {
            p.is_empty()
                || !p
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
        })
    {
        return Err("invalid workload assertion".into());
    }
    Ok(Zeroizing::new(value.to_string()))
}

#[cfg(test)]
mod https_tests;
