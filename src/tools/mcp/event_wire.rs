//! Stateless Streamable HTTP delivery for the MCP Events extension.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};

use super::{admission::StaleLogin, object};
use agentkit_mcp::{McpHttpClient, StreamableHttpTransportConfig};
use base64::{Engine, engine::general_purpose::STANDARD};
use futures_util::StreamExt;
use reqwest::{
    StatusCode,
    header::{AUTHORIZATION, HOST, HeaderName, HeaderValue},
};
use rmcp::{
    model::{ClientJsonRpcMessage, ServerJsonRpcMessage},
    transport::streamable_http_client::{
        StreamableHttpClient, StreamableHttpError, StreamableHttpPostResponse,
    },
};
use serde::Deserialize;
use serde_json::Value;

const MAX_PAGES: usize = 32;
const MAX_CATALOG_BYTES: usize = 4 * 1024 * 1024;
const MAX_EVENTS: usize = 50;
const MAX_BATCH_BYTES: usize = 64 * 1024;
const MAX_REDIRECTS: usize = 10;
const PROTOCOL_VERSION: &str = "2026-07-28";
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

struct Endpoint {
    uri: Arc<str>,
    transport: Transport,
    headers: HashMap<HeaderName, HeaderValue>,
}

enum Transport {
    Static {
        client: reqwest::Client,
        token: Option<String>,
    },
    Custom {
        client: Arc<dyn McpHttpClient>,
        auth_header: Option<String>,
    },
}

#[derive(Clone)]
pub(super) struct Client(Arc<Endpoint>);

#[derive(Debug)]
pub(super) enum Failure {
    Auth,
    Retry,
    RetryAfter(Duration),
    Stop(String),
}

impl std::fmt::Display for Failure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Auth => formatter.write_str("MCP Events request is not authorized"),
            Self::Retry | Self::RetryAfter(_) => {
                formatter.write_str("MCP Events request temporarily unavailable")
            }
            Self::Stop(message) => formatter.write_str(message),
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Batch {
    pub events: Vec<Value>,
    pub cursor: Option<String>,
    pub truncated: bool,
    pub has_more: bool,
    pub next_poll_ms: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Page {
    events: Vec<Value>,
    next_cursor: Option<String>,
}

enum Response {
    Value(Value),
    TooLarge,
}

fn shared_static_client() -> Result<reqwest::Client, String> {
    static CLIENT: crate::http_client::SharedHttpClient =
        crate::http_client::SharedHttpClient::new();
    CLIENT.get_or_try_init(|| {
        reqwest::Client::builder()
            .redirect(same_origin_redirects())
            .build()
            .map_err(|_| "could not build the MCP Events HTTP client".to_owned())
    })
}

impl Client {
    pub(super) fn new(
        config: &StreamableHttpTransportConfig,
        allow_custom_host: bool,
    ) -> Result<Self, String> {
        let url = url::Url::parse(&config.url).map_err(|_| "invalid MCP Events endpoint")?;
        if !matches!(url.scheme(), "http" | "https")
            || !url.username().is_empty()
            || url.password().is_some()
            || url.fragment().is_some()
        {
            return Err("invalid MCP Events endpoint".into());
        }
        let transport = if let Some(client) = &config.http_client {
            Transport::Custom {
                client: client.clone(),
                auth_header: config.bearer_token.clone(),
            }
        } else {
            Transport::Static {
                client: shared_static_client()?,
                token: config.bearer_token.clone(),
            }
        };
        let headers = config
            .headers
            .iter()
            .filter(|(name, _)| {
                !reserved_header(name)
                    && !(config.http_client.is_some()
                        && (*name == AUTHORIZATION || (*name == HOST && !allow_custom_host)))
            })
            .cloned()
            .collect();
        Ok(Self(Arc::new(Endpoint {
            uri: Arc::from(config.url.as_str()),
            transport,
            headers,
        })))
    }

    pub(super) async fn list(&self) -> Result<Vec<Value>, Failure> {
        self.catalog(None).await
    }

    pub(super) async fn lookup(&self, names: &[&str]) -> Result<Vec<Value>, Failure> {
        self.catalog(Some(names.iter().copied().collect())).await
    }

    async fn catalog(&self, mut remaining: Option<HashSet<&str>>) -> Result<Vec<Value>, Failure> {
        let mut events = Vec::new();
        let mut cursor = None;
        let mut seen = HashSet::new();
        let mut bytes = 0;
        for _ in 0..MAX_PAGES {
            if remaining.as_ref().is_some_and(HashSet::is_empty) {
                return Ok(events);
            }
            let params = cursor.map_or_else(
                || object([]),
                |cursor| object([("cursor", Value::String(cursor))]),
            );
            let Response::Value(value) =
                self.request("events/list", params, HashMap::new()).await?
            else {
                return Err(Failure::Stop(
                    "MCP event catalog exceeds the size limit".into(),
                ));
            };
            let page: Page = serde_json::from_value(value)
                .map_err(|_| Failure::Stop("invalid events/list result".into()))?;
            for event in page.events {
                let Some(name) = event.get("name").and_then(Value::as_str) else {
                    continue;
                };
                if remaining
                    .as_ref()
                    .is_some_and(|names| !names.contains(name))
                {
                    continue;
                }
                let Some(schema) = event.get("inputSchema") else {
                    continue;
                };
                if param_headers(schema, &Value::Null).is_err() {
                    tracing::warn!("ignoring an MCP event with invalid routing annotations");
                    continue;
                }
                let Some(event_bytes) = crate::compose_output::value_json_bytes_within(
                    &event,
                    MAX_CATALOG_BYTES - bytes,
                ) else {
                    return Err(Failure::Stop(
                        "MCP event catalog exceeds the size limit".into(),
                    ));
                };
                bytes += event_bytes;
                if let Some(names) = &mut remaining {
                    names.remove(name);
                }
                events.push(event);
                if remaining.as_ref().is_some_and(HashSet::is_empty) {
                    return Ok(events);
                }
            }
            let Some(next_cursor) = page.next_cursor else {
                return Ok(events);
            };
            bytes += next_cursor.len();
            if bytes > MAX_CATALOG_BYTES {
                return Err(Failure::Stop(
                    "MCP event catalog exceeds the size limit".into(),
                ));
            }
            if !seen.insert(next_cursor.clone()) {
                return Err(Failure::Stop(
                    "MCP event catalog repeated a pagination cursor".into(),
                ));
            }
            cursor = Some(next_cursor);
        }
        Err(Failure::Stop(
            "MCP event catalog exceeds the page limit".into(),
        ))
    }

    pub(super) async fn poll(
        &self,
        name: &str,
        arguments: &Value,
        cursor: Option<&str>,
        schema: &Value,
    ) -> Result<Batch, Failure> {
        let mut headers = param_headers(schema, arguments).map_err(Failure::Stop)?;
        headers.insert(
            HeaderName::from_static("mcp-name"),
            routing_value(name).map_err(Failure::Stop)?,
        );
        // Shrink a large page without advancing its cursor. A server that honors
        // maxEvents will return the remaining occurrences on subsequent polls.
        let mut max_events = MAX_EVENTS;
        let value = loop {
            let reply = self
                .request(
                    "events/poll",
                    object([
                        ("name", name.into()),
                        ("arguments", arguments.clone()),
                        ("cursor", cursor.into()),
                        ("maxEvents", max_events.into()),
                    ]),
                    headers.clone(),
                )
                .await?;
            let count = match reply {
                Response::Value(value) => {
                    let count = value["events"].as_array().map_or(0, Vec::len);
                    if count > max_events {
                        return Err(Failure::Stop(
                            "events/poll exceeded the requested maximum count".into(),
                        ));
                    }
                    if crate::compose_output::value_json_bytes_within(&value, MAX_BATCH_BYTES)
                        .is_some()
                    {
                        break value;
                    }
                    count
                }
                Response::TooLarge => max_events,
            };
            if count < 2 {
                return Err(Failure::Stop(
                    "A single MCP event or its poll metadata exceeds 64 KiB".into(),
                ));
            }
            max_events = count / 2;
        };
        let batch: Batch = serde_json::from_value(value)
            .map_err(|_| Failure::Stop("invalid events/poll result".into()))?;
        if batch.events.iter().any(|event| {
            event.get("name").and_then(Value::as_str) != Some(name)
                || !event["eventId"]
                    .as_str()
                    .is_some_and(|id| !id.is_empty() && id.len() <= 1024)
                || !event.get("timestamp").is_some_and(Value::is_string)
                || !event.get("data").is_some_and(Value::is_object)
        }) {
            return Err(Failure::Stop("invalid events/poll event batch".into()));
        }
        Ok(batch)
    }

    async fn request(
        &self,
        method: &'static str,
        mut params: Value,
        mut routing_headers: HashMap<HeaderName, HeaderValue>,
    ) -> Result<Response, Failure> {
        params["_meta"] = object([
            (
                "io.modelcontextprotocol/protocolVersion",
                PROTOCOL_VERSION.into(),
            ),
            (
                "io.modelcontextprotocol/clientInfo",
                object([
                    ("name", "kit".into()),
                    ("version", env!("CARGO_PKG_VERSION").into()),
                ]),
            ),
            (
                "io.modelcontextprotocol/clientCapabilities",
                object([(
                    "extensions",
                    object([(super::event_search::EXTENSION, object([]))]),
                )]),
            ),
        ]);
        let mut id = [0u8; 16];
        getrandom::fill(&mut id)
            .map_err(|_| Failure::Stop("could not generate an MCP request ID".into()))?;
        let id = STANDARD.encode(id);
        let message: ClientJsonRpcMessage = serde_json::from_value(object([
            ("jsonrpc", "2.0".into()),
            ("id", id.clone().into()),
            ("method", method.into()),
            ("params", params),
        ]))
        .map_err(|_| Failure::Stop("could not construct the MCP Events request".into()))?;
        routing_headers.insert(
            HeaderName::from_static("mcp-method"),
            HeaderValue::from_static(method),
        );
        routing_headers.insert(
            HeaderName::from_static("mcp-protocol-version"),
            HeaderValue::from_static(PROTOCOL_VERSION),
        );
        let mut headers = self.0.headers.clone();
        headers.extend(routing_headers);
        tokio::time::timeout(REQUEST_TIMEOUT, async {
            let response = match &self.0.transport {
                Transport::Static { client, token } => {
                    client
                        .post_message(self.0.uri.clone(), message, None, token.clone(), headers)
                        .await
                }
                Transport::Custom {
                    client,
                    auth_header,
                } => {
                    client
                        .post_message(
                            self.0.uri.clone(),
                            message,
                            None,
                            auth_header.clone(),
                            headers,
                        )
                        .await
                }
            };
            let response = match response {
                Err(StreamableHttpError::ResponseBodyTooLarge { .. }) => {
                    return Ok(Response::TooLarge);
                }
                Err(error) => return Err(transport_failure(error)),
                Ok(response) => response,
            };
            let response = match response {
                StreamableHttpPostResponse::Json(response, _) => response,
                StreamableHttpPostResponse::Sse(mut stream, _) => {
                    let mut response = None;
                    for _ in 0..64 {
                        let item = stream.next().await.ok_or(Failure::Retry)?;
                        let item = item.map_err(|_| Failure::Retry)?;
                        let Some(data) = item.data.filter(|data| !data.is_empty()) else {
                            continue;
                        };
                        let message = serde_json::from_str(&data)
                            .map_err(|_| Failure::Stop("invalid MCP Events SSE message".into()))?;
                        if !matches!(message, ServerJsonRpcMessage::Notification(_)) {
                            response = Some(message);
                            break;
                        }
                    }
                    response.ok_or_else(|| {
                        Failure::Stop("MCP Events SSE response exceeds the message limit".into())
                    })?
                }
                _ => {
                    return Err(Failure::Stop("MCP Events response was empty".into()));
                }
            };
            result(response, &id).map(Response::Value)
        })
        .await
        .unwrap_or(Err(Failure::Retry))
    }
}

// Preserve the ordinary MCP client's same-origin, POST-preserving redirect
// behavior. Never forward routing or credential headers across origins.
fn same_origin_redirects() -> reqwest::redirect::Policy {
    reqwest::redirect::Policy::custom(|attempt| {
        let preserves_body = matches!(
            attempt.status(),
            StatusCode::TEMPORARY_REDIRECT | StatusCode::PERMANENT_REDIRECT
        );
        let same_origin = attempt
            .previous()
            .first()
            .is_some_and(|url| url.origin() == attempt.url().origin());
        if !preserves_body || !same_origin {
            attempt.stop()
        } else if attempt.previous().len() > MAX_REDIRECTS {
            attempt.error("MCP Events redirect limit exceeded")
        } else {
            attempt.follow()
        }
    })
}

fn reserved_header(name: &HeaderName) -> bool {
    name.as_str().starts_with("mcp-param-")
        || matches!(
            name.as_str(),
            "mcp-method"
                | "mcp-name"
                | "mcp-protocol-version"
                | "mcp-session-id"
                | "last-event-id"
                | "accept"
                | "content-type"
        )
}

fn result(response: ServerJsonRpcMessage, id: &str) -> Result<Value, Failure> {
    let id = rmcp::model::RequestId::String(Arc::from(id));
    let value = match response {
        ServerJsonRpcMessage::Response(response) if response.id == id => {
            serde_json::to_value(response.result)
                .map_err(|_| Failure::Stop("invalid MCP Events result".into()))?
        }
        ServerJsonRpcMessage::Error(response) if response.id.as_ref() == Some(&id) => {
            let code = response.error.code.0;
            // Server-provided text and error data may echo subscription arguments.
            return Err(match code {
                -32603 | -32025 => Failure::Retry,
                _ => Failure::Stop(format!("MCP Events request rejected (JSON-RPC {code})")),
            });
        }
        _ => return Err(Failure::Stop("unmatched MCP Events response".into())),
    };
    if value.get("resultType").and_then(Value::as_str) != Some("complete") {
        return Err(Failure::Stop("invalid MCP Events resultType".into()));
    }
    Ok(value)
}

fn transport_failure(error: StreamableHttpError<reqwest::Error>) -> Failure {
    match error {
        StreamableHttpError::AuthRequired(_) => Failure::Auth,
        // rmcp 3.9.0 keeps a bare 401 as an UnexpectedServerResponse. The
        // transport puts its status before the body; never surface the body.
        StreamableHttpError::UnexpectedServerResponse(message)
            if message.starts_with("HTTP 401 Unauthorized:") =>
        {
            Failure::Auth
        }
        StreamableHttpError::HttpStatus(status) if status.status == 401 => Failure::Auth,
        StreamableHttpError::Client(error) if error.status() == Some(StatusCode::UNAUTHORIZED) => {
            Failure::Auth
        }
        StreamableHttpError::InsufficientScope(_) => {
            Failure::Stop("MCP Events request is not authorized".into())
        }
        StreamableHttpError::HttpStatus(status) if status.status == 429 || status.status >= 500 => {
            status
                .retry_after
                .as_deref()
                .and_then(|value| {
                    let mut headers = reqwest::header::HeaderMap::new();
                    headers.insert(reqwest::header::RETRY_AFTER, value.trim().parse().ok()?);
                    agentkit_http::retry_hint(&headers)
                })
                .map_or(Failure::Retry, Failure::RetryAfter)
        }
        StreamableHttpError::Client(error)
            if error.is_timeout()
                || error.is_connect()
                || error.is_request()
                || error.is_body()
                // reqwest bytes_stream maps interrupted frames to Decode. rmcp
                // parses complete JSON separately as UnexpectedServerResponse.
                || error.is_decode() =>
        {
            Failure::Retry
        }
        StreamableHttpError::Io(error)
            if error
                .get_ref()
                .is_some_and(|cause| cause.is::<StaleLogin>()) =>
        {
            Failure::Stop(StaleLogin.to_string())
        }
        StreamableHttpError::Io(_) | StreamableHttpError::UnexpectedEndOfStream => Failure::Retry,
        _ => Failure::Stop("MCP Events HTTP request failed".into()),
    }
}

fn routing_value(value: &str) -> Result<HeaderValue, String> {
    if value.trim() != value
        || !value.bytes().all(|byte| (b' '..=b'~').contains(&byte))
        || (value.starts_with("=?base64?") && value.ends_with("?="))
    {
        format!("=?base64?{}?=", STANDARD.encode(value)).parse()
    } else {
        value.parse()
    }
    .map_err(|_| "invalid MCP Events routing header value".into())
}

fn param_headers(
    schema: &Value,
    arguments: &Value,
) -> Result<HashMap<HeaderName, HeaderValue>, String> {
    let mut seen = HashSet::new();
    let mut headers = HashMap::new();
    let mut pending = vec![(schema, Some(arguments), false, true)];
    while let Some((schema, argument, property, on_chain)) = pending.pop() {
        if let Some(annotation) = schema.get("x-mcp-header") {
            let name = annotation
                .as_str()
                .filter(|name| !name.is_empty())
                .and_then(|name| {
                    HeaderName::from_bytes(format!("mcp-param-{name}").as_bytes()).ok()
                })
                .filter(|name| seen.insert(name.clone()));
            let kind = schema.get("type").and_then(Value::as_str);
            let Some(name) = name.filter(|_| {
                property && on_chain && matches!(kind, Some("string" | "integer" | "boolean"))
            }) else {
                return Err("invalid MCP Events x-mcp-header annotation".into());
            };
            let value = match argument {
                Some(Value::String(value)) if kind == Some("string") => Some(routing_value(value)?),
                Some(Value::Number(value))
                    if kind == Some("integer")
                        && (value.is_i64()
                            || value.is_u64()
                            || value.as_f64().is_some_and(|n| n.fract() == 0.0)) =>
                {
                    Some(routing_value(&value.to_string())?)
                }
                Some(Value::Bool(value)) if kind == Some("boolean") => {
                    Some(HeaderValue::from_static(if *value {
                        "true"
                    } else {
                        "false"
                    }))
                }
                None => None,
                _ => return Err("invalid value for an MCP Events routing argument".into()),
            };
            if let Some(value) = value {
                headers.insert(name, value);
            }
        }
        match schema {
            Value::Object(object) => {
                for (key, child) in object {
                    match key.as_str() {
                        "properties" | "$defs" | "definitions" | "dependentSchemas"
                        | "patternProperties" | "dependencies" => {
                            if let Some(properties) = child.as_object() {
                                let direct = key == "properties" && on_chain;
                                pending.extend(properties.iter().map(|(key, value)| {
                                    (
                                        value,
                                        argument.and_then(|value| value.get(key)),
                                        direct,
                                        direct,
                                    )
                                }));
                            }
                        }
                        "additionalProperties"
                        | "unevaluatedProperties"
                        | "propertyNames"
                        | "allOf"
                        | "anyOf"
                        | "oneOf"
                        | "not"
                        | "if"
                        | "then"
                        | "else"
                        | "items"
                        | "prefixItems"
                        | "additionalItems"
                        | "unevaluatedItems"
                        | "contains"
                        | "contentSchema" => pending.push((child, None, false, false)),
                        // A non-schema keyword may carry arbitrary data, including
                        // properties literally named `x-mcp-header`.
                        _ => {}
                    }
                }
            }
            Value::Array(items) => {
                pending.extend(items.iter().map(|item| (item, None, false, false)));
            }
            _ => {}
        }
    }
    Ok(headers)
}

#[cfg(test)]
#[allow(clippy::disallowed_macros, clippy::disallowed_methods)]
mod tests;
