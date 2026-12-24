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

struct Session<'a> {
    client: Client,
    endpoint: &'a str,
    login: &'a Login,
    headers: header::HeaderMap,
}

impl<'a> Session<'a> {
    async fn open(login: &'a Login, endpoint: &'a str) -> Result<Self, ToolError> {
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
        let response = session.send("initialize", Some(1), init).await?;
        if let Some(id) = response.headers().get(SESSION_ID) {
            let mut id = id.clone();
            id.set_sensitive(true);
            session.headers.insert(SESSION_ID, id);
        }
        let mut remaining = MAX_RESULT;
        let result = read_result(response, 1, &mut remaining).await?;
        if result.get("protocolVersion").and_then(Value::as_str) != Some(VERSION) {
            return Err(failure("Unsupported Sound MCP protocol version"));
        }
        session.headers.insert(
            "mcp-protocol-version",
            header::HeaderValue::from_static(VERSION),
        );
        check_status(
            &session
                .send("notifications/initialized", None, object([]))
                .await?,
        )?;
        Ok(session)
    }

    async fn send(
        &self,
        method: &str,
        id: Option<u64>,
        params: Value,
    ) -> Result<Response, ToolError> {
        let mut request = object([
            ("jsonrpc", "2.0".into()),
            ("method", method.into()),
            ("params", params),
        ]);
        if let Some(id) = id {
            request["id"] = id.into();
        }
        let post = |token: &auth::TokenRecord| {
            self.client
                .post(self.endpoint)
                .headers(self.headers.clone())
                .header(header::ACCEPT, "application/json, text/event-stream")
                .header("originator", "kit")
                .header("ChatGPT-Account-ID", self.login.account())
                .bearer_auth(token.access_token())
                .json(&request)
                .send()
        };
        let token = self.login.token(None).await?;
        let response = post(&token).await.map_err(|_| {
            if method == "tools/call" {
                failure("Sound transport failed; outcome unknown, do not resubmit")
            } else {
                failure("Sound transport failed")
            }
        })?;
        // Only the handshake can retry. Re-check the binding after refresh.
        if method == "initialize" && response.status() == StatusCode::UNAUTHORIZED {
            let refreshed = self.login.token(Some(token)).await?;
            return post(&refreshed)
                .await
                .map_err(|_| failure("Sound transport failed"));
        }
        Ok(response)
    }

    async fn discover(&self) -> Result<Vec<Value>, ToolError> {
        let mut params = object([]);
        let mut remaining = MAX_CATALOG;
        let mut tools = Vec::new();
        for id in 2..2 + MAX_PAGES {
            let response = self.send("tools/list", Some(id), params).await?;
            let mut page = read_result(response, id, &mut remaining).await?;
            let entries = page["tools"]
                .as_array_mut()
                .ok_or_else(|| failure("Invalid Sound tool catalog"))?;
            for tool in entries {
                if let Some(name) = tool["name"].as_str().filter(|name| NAMES.contains(name)) {
                    if tools.iter().any(|t: &Value| t["name"] == name) {
                        return Err(failure("Duplicate Sound tool in catalog"));
                    }
                    tools.push(tool.take());
                }
            }
            match page.get("nextCursor") {
                None | Some(Value::Null) => return Ok(tools),
                Some(Value::String(cursor)) if !cursor.is_empty() => {
                    params = object([("cursor", cursor.as_str().into())])
                }
                _ => return Err(failure("Invalid Sound catalog cursor")),
            }
        }
        Err(failure("Too many pages in the Sound catalog"))
    }

    async fn call(&self, name: &str, args: Value) -> Result<Value, ToolError> {
        let params = object([("name", name.into()), ("arguments", args)]);
        let response = self.send("tools/call", Some(2), params).await?;
        let mut remaining = MAX_RESULT;
        read_result(response, 2, &mut remaining)
            .await
            .map_err(|e| failure(format!("{e}; Sound outcome unknown, do not resubmit")))
    }
}

pub(super) async fn discover(login: &Login) -> Result<Vec<Value>, ToolError> {
    // Bound the whole search, not just each page. Catalog discovery is part
    // of tool_search, which may also be returning unrelated MCP results.
    tokio::time::timeout(Duration::from_secs(60), async {
        Session::open(login, ENDPOINT).await?.discover().await
    })
    .await
    .map_err(|_| failure("Sound catalog discovery timed out"))?
}

pub(super) async fn call(login: &Login, name: &str, args: Value) -> Result<Value, ToolError> {
    if !NAMES.contains(&name) || !args.is_object() {
        return Err(ToolError::InvalidInput(
            "Invalid Sound tool or arguments".into(),
        ));
    }
    Session::open(login, ENDPOINT).await?.call(name, args).await
}

fn check_status(response: &Response) -> Result<(), ToolError> {
    if !response.status().is_success() {
        return Err(failure(format!(
            "Sound returned HTTP {}",
            response.status().as_u16()
        )));
    }
    Ok(())
}

// Bound decompressed bytes across pages, including SSE comments and progress
// events. Stop as soon as a matching result arrives, even on an open stream.
async fn read_result(
    mut response: Response,
    id: u64,
    remaining: &mut usize,
) -> Result<Value, ToolError> {
    check_status(&response)?;
    let stream = match response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|h| h.to_str().ok())
        .and_then(|v| v.split(';').next())
        .map(str::trim)
    {
        Some("application/json") => false,
        Some("text/event-stream") => true,
        _ => return Err(failure("Unexpected Sound response type")),
    };
    let mut body = Vec::new();
    let mut event = Vec::new();
    let mut start = 0;
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| failure("Sound response interrupted"))?
    {
        *remaining = remaining
            .checked_sub(chunk.len())
            .ok_or_else(|| failure("Sound response too large"))?;
        let offset = body.len();
        body.extend_from_slice(&chunk);
        if !stream {
            continue;
        }
        for (index, byte) in chunk.iter().enumerate() {
            if *byte != b'\n' {
                continue;
            }
            let line = &body[start..offset + index];
            let line = line.strip_suffix(b"\r").unwrap_or(line);
            start = offset + index + 1;
            if let Some(data) = line.strip_prefix(b"data:") {
                event.extend_from_slice(data);
                event.push(b'\n');
            } else if line.is_empty() && !event.is_empty() {
                if let Some(result) = parse_result(&event, id)? {
                    return Ok(result);
                }
                event.clear();
            }
        }
    }
    if !stream && let Some(result) = parse_result(&body, id)? {
        return Ok(result);
    }
    Err(failure("Missing Sound response"))
}

fn parse_result(bytes: &[u8], id: u64) -> Result<Option<Value>, ToolError> {
    let mut message: Value =
        serde_json::from_slice(bytes).map_err(|_| failure("Invalid Sound response"))?;
    if message["id"].as_u64() != Some(id) || message.get("method").is_some() {
        return Ok(None);
    }
    if message["jsonrpc"] != "2.0"
        || message.get("error").is_some()
        || !message["result"].is_object()
    {
        // Never expose raw server errors: they can contain signed resource URLs.
        return Err(failure("Sound MCP request failed"));
    }
    Ok(Some(message["result"].take()))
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
