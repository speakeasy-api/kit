//! The hosted Apps endpoint uses ChatGPT login, not MCP OAuth. Establish a
//! fresh session for each operation: reconnecting must never replay tools/call.
use std::time::Duration;

use agentkit_tools_core::ToolError;
use reqwest::{Client, Response, StatusCode, header};
use serde_json::Value;

use super::{super::object, NAMES};
use crate::{
    credentials::CredentialStorage, http_client::SharedHttpClient, provider::openai_auth as auth,
};

const ENDPOINT: &str = "https://chatgpt.com/backend-api/ps/mcp";
const VERSION: &str = "2025-06-18";
const SESSION_ID: &str = "mcp-session-id";
const MAX_CATALOG: usize = 16 * 1024 * 1024;
const MAX_RESULT: usize = 1024 * 1024;
const MAX_PAGES: u64 = 32;

fn failure(message: impl Into<String>) -> ToolError {
    ToolError::ExecutionFailed(message.into())
}

// One logical operation may span discovery, submission, and many status
// checks. Allow token refresh within a login, but never switch principals or
// cross a logout/login boundary, even when the account ID is unchanged.
#[derive(Clone)]
pub(super) struct Login {
    storage: CredentialStorage,
    binding: auth::CredentialBinding,
}

impl Login {
    pub(super) fn from_binding(
        storage: CredentialStorage,
        binding: auth::CredentialBinding,
    ) -> Self {
        Self { storage, binding }
    }

    pub(super) fn binding(&self) -> &auth::CredentialBinding {
        &self.binding
    }

    #[cfg(test)]
    pub(super) async fn bind(storage: &CredentialStorage) -> Result<Self, ToolError> {
        let record = load_token(storage, None).await?;
        Ok(Self {
            storage: storage.clone(),
            binding: record.binding().map_err(|e| failure(e.to_string()))?,
        })
    }

    pub(super) fn account(&self) -> &str {
        &self.binding.account_id
    }

    async fn token(
        &self,
        rejected: Option<auth::TokenRecord>,
    ) -> Result<auth::TokenRecord, ToolError> {
        let record = load_token(&self.storage, rejected).await?;
        if record.binding().map_err(|e| failure(e.to_string()))? != self.binding {
            return Err(failure("ChatGPT login changed; Sound request not sent"));
        }
        Ok(record)
    }
}

async fn load_token(
    storage: &CredentialStorage,
    rejected: Option<auth::TokenRecord>,
) -> Result<auth::TokenRecord, ToolError> {
    let storage = storage.clone();
    tokio::task::spawn_blocking(move || {
        let deadline = auth::checked_deadline(Duration::from_secs(30))?;
        match rejected {
            Some(previous) => {
                auth::refresh_after_unauthorized(&storage, previous.access_token(), deadline)
            }
            None => auth::access_token(&storage, deadline),
        }
    })
    .await
    .map_err(|_| failure("Sound authentication worker failed"))?
    .map_err(|e| failure(e.to_string()))
}

async fn client() -> Result<Client, ToolError> {
    static CLIENT: SharedHttpClient = SharedHttpClient::new();
    CLIENT
        .get_or_try_init_async(|| {
            Client::builder()
                .retry(reqwest::retry::never())
                .redirect(reqwest::redirect::Policy::none())
                .user_agent(concat!("kit/", env!("CARGO_PKG_VERSION")))
                .connect_timeout(Duration::from_secs(15))
                .timeout(Duration::from_secs(180))
                .build()
                .map_err(|_| failure("Could not initialize the Sound client"))
        })
        .await
}

mod response;

// Only status lookups may be repeated. Classify transport failures at the
// boundary rather than guessing from a server's error text.
#[derive(Debug)]
enum RequestError {
    Permanent(ToolError),
    Authentication(ToolError),
    Rejected(Box<auth::TokenRecord>),
    Transient(&'static str),
    Status(StatusCode),
}

impl From<ToolError> for RequestError {
    fn from(error: ToolError) -> Self {
        Self::Permanent(error)
    }
}

impl From<RequestError> for ToolError {
    fn from(error: RequestError) -> Self {
        match error {
            RequestError::Permanent(error) | RequestError::Authentication(error) => error,
            RequestError::Transient(message) => failure(message),
            RequestError::Rejected(_) => failure("Sound returned HTTP 401"),
            RequestError::Status(code) => failure(format!("Sound returned HTTP {}", code.as_u16())),
        }
    }
}

impl RequestError {
    fn transient(&self) -> bool {
        matches!(
            self,
            Self::Transient(_)
                | Self::Status(
                    StatusCode::REQUEST_TIMEOUT
                        | StatusCode::INTERNAL_SERVER_ERROR
                        | StatusCode::BAD_GATEWAY
                        | StatusCode::SERVICE_UNAVAILABLE
                        | StatusCode::GATEWAY_TIMEOUT
                )
        )
    }
}

struct Session<'a> {
    client: Client,
    endpoint: &'a str,
    login: &'a Login,
    headers: header::HeaderMap,
}

// Drop also covers cancellation while polling and a rejected handshake after
// a session was allocated. Cleanup is best effort (including HTTP 405). Never
// send an old session ID under a replacement login or replay a tool request.
impl Drop for Session<'_> {
    fn drop(&mut self) {
        if !self.headers.contains_key(SESSION_ID) {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let delete = self
            .client
            .delete(self.endpoint)
            .headers(self.headers.clone());
        let login = self.login.clone();
        runtime.spawn(async move {
            let _ = tokio::time::timeout(Duration::from_secs(5), async {
                if let Ok(token) = login.token(None).await {
                    let _ = authenticated(delete, &login, &token).send().await;
                }
            })
            .await;
        });
    }
}

fn authenticated(
    request: reqwest::RequestBuilder,
    login: &Login,
    token: &auth::TokenRecord,
) -> reqwest::RequestBuilder {
    request
        .header(header::ACCEPT, "application/json, text/event-stream")
        .header("originator", "kit")
        .header("ChatGPT-Account-ID", login.account())
        .bearer_auth(token.access_token())
}

impl<'a> Session<'a> {
    async fn open(login: &'a Login, endpoint: &'a str) -> Result<Self, RequestError> {
        let mut session = Self {
            client: client().await?,
            endpoint,
            login,
            headers: header::HeaderMap::new(),
        };
        let init = object([
            ("protocolVersion", VERSION.into()),
            ("capabilities", object([])),
            (
                "clientInfo",
                object([
                    ("name", "kit".into()),
                    ("version", env!("CARGO_PKG_VERSION").into()),
                ]),
            ),
        ]);
        let response = session.request("initialize", Some(1), init).await?;
        if let Some(id) = response.headers().get(SESSION_ID) {
            let mut id = id.clone();
            id.set_sensitive(true);
            session.headers.insert(SESSION_ID, id);
        }
        session.headers.insert(
            "mcp-protocol-version",
            header::HeaderValue::from_static(VERSION),
        );
        let mut remaining = MAX_RESULT;
        let result = session.read_result(response, 1, &mut remaining).await?;
        if result.get("protocolVersion").and_then(Value::as_str) != Some(VERSION) {
            return Err(failure("Unsupported Sound MCP protocol version").into());
        }
        session
            .request("notifications/initialized", None, object([]))
            .await?;
        Ok(session)
    }

    async fn request(
        &self,
        method: &str,
        id: Option<u64>,
        params: Value,
    ) -> Result<Response, RequestError> {
        let mut request = object([
            ("jsonrpc", "2.0".into()),
            ("method", method.into()),
            ("params", params),
        ]);
        if let Some(id) = id {
            request["id"] = id.into();
        }
        self.post(&request, method == "initialize").await
    }

    async fn post(&self, request: &Value, initialize: bool) -> Result<Response, RequestError> {
        let post = |token: &auth::TokenRecord| {
            let req = self
                .client
                .post(self.endpoint)
                .headers(self.headers.clone())
                .json(request);
            authenticated(req, self.login, token).send()
        };
        let token = self
            .login
            .token(None)
            .await
            .map_err(RequestError::Authentication)?;
        let mut response = post(&token)
            .await
            .map_err(|_| RequestError::Transient("Sound transport failed"))?;
        if initialize && response.status() == StatusCode::UNAUTHORIZED {
            let refreshed = self.login.token(Some(token)).await?;
            response = post(&refreshed)
                .await
                .map_err(|_| RequestError::Transient("Sound transport failed"))?;
        } else if response.status() == StatusCode::UNAUTHORIZED && request["method"] == "tools/call"
        {
            return Err(RequestError::Rejected(Box::new(token)));
        }
        if !response.status().is_success() {
            return Err(RequestError::Status(response.status()));
        }
        Ok(response)
    }

    async fn discover(&self) -> Result<Vec<Value>, RequestError> {
        let mut params = object([]);
        let mut remaining = MAX_CATALOG;
        let mut tools = Vec::new();
        for id in 2..2 + MAX_PAGES {
            let response = self.request("tools/list", Some(id), params).await?;
            let mut page = self.read_result(response, id, &mut remaining).await?;
            let entries = page["tools"]
                .as_array_mut()
                .ok_or_else(|| failure("Invalid Sound tool catalog"))?;
            for tool in entries {
                if let Some(name) = tool["name"].as_str().filter(|name| NAMES.contains(name)) {
                    if tools.iter().any(|t: &Value| t["name"] == name) {
                        return Err(failure("Duplicate Sound tool in catalog").into());
                    }
                    tools.push(tool.take());
                }
            }
            match page.get("nextCursor") {
                None | Some(Value::Null) => return Ok(tools),
                Some(Value::String(cursor)) => {
                    params = object([("cursor", cursor.as_str().into())])
                }
                _ => return Err(failure("Invalid Sound catalog cursor").into()),
            }
        }
        Err(failure("Too many pages in the Sound catalog").into())
    }

    async fn call(&self, id: u64, name: &str, args: Value) -> Result<Value, RequestError> {
        let params = object([("name", name.into()), ("arguments", args)]);
        let response = self.request("tools/call", Some(id), params).await?;
        let mut remaining = MAX_RESULT;
        self.read_result(response, id, &mut remaining).await
    }
}

pub(super) async fn discover(login: &Login) -> Result<Vec<Value>, ToolError> {
    tokio::time::timeout(Duration::from_secs(60), async {
        Session::open(login, ENDPOINT).await?.discover().await
    })
    .await
    .map_err(|_| failure("Sound catalog discovery timed out"))?
    .map_err(Into::into)
}

/// The caller owns one operation across lookup, submission and polling. A
/// local history lookup need never initialize a remote session.
pub(super) struct Operation<'a> {
    login: &'a Login,
    endpoint: &'a str,
    session: Option<Session<'a>>,
    next_id: u64,
}

impl<'a> Operation<'a> {
    pub(super) fn new(login: &'a Login) -> Self {
        Self {
            login,
            endpoint: ENDPOINT,
            session: None,
            next_id: 2,
        }
    }

    async fn send(&mut self, name: &str, args: Value) -> Result<Value, RequestError> {
        let session = match &mut self.session {
            Some(session) => session,
            slot @ None => slot.insert(Session::open(self.login, self.endpoint).await?),
        };
        let id = self.next_id;
        self.next_id += 1;
        session.call(id, name, args).await
    }

    pub(super) async fn call(&mut self, name: &str, args: Value) -> Result<Value, ToolError> {
        if !NAMES.contains(&name) || !args.is_object() {
            return Err(ToolError::InvalidInput(
                "Invalid Sound tool or arguments".into(),
            ));
        }
        if name != "sound.get_audio_result" {
            let submission = matches!(
                name,
                "sound.generate_audio" | "sound.extend_audio" | "sound.create_voice"
            );
            return self.send(name, args).await.map_err(|error| {
                let sent =
                    self.session.is_some() && !matches!(error, RequestError::Authentication(_));
                let error = ToolError::from(error);
                if submission && sent {
                    failure(format!("{error}; Sound outcome unknown, do not resubmit"))
                } else {
                    error
                }
            });
        }
        // The caller's polling deadline also bounds these read-only retries.
        // A 404 on a stateful connection signals an expired MCP session.
        let mut delays = [1, 2, 4].into_iter();
        let mut reopened = false;
        let mut refreshed = false;
        loop {
            let error = match self.send(name, args.clone()).await {
                Ok(value) => return Ok(value),
                // A long-running session may outlive its token. Refresh once
                // per lookup, even across transient or expired-session retries.
                Err(RequestError::Rejected(token)) if !refreshed => {
                    self.login.token(Some(*token)).await?;
                    refreshed = true;
                    continue;
                }
                Err(e) => e,
            };
            if !reopened
                && matches!(error, RequestError::Status(StatusCode::NOT_FOUND))
                && self
                    .session
                    .as_ref()
                    .is_some_and(|s| s.headers.contains_key(SESSION_ID))
            {
                reopened = true;
                self.session = None;
                continue;
            }
            if error.transient()
                && let Some(delay) = delays.next()
            {
                tokio::time::sleep(Duration::from_secs(delay)).await;
                continue;
            }
            return Err(error.into());
        }
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
mod tests;
