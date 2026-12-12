//! Stateless Streamable HTTP delivery for the MCP Events extension.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};

use super::object;
use agentkit_mcp::{McpHttpClient, StreamableHttpTransportConfig};
use base64::{Engine, engine::general_purpose::STANDARD};
use futures_util::StreamExt;
use reqwest::header::{HeaderName, HeaderValue};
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
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

struct Endpoint {
    uri: Arc<str>,
    transport: Transport,
}

enum Transport {
    Static {
        client: reqwest::Client,
        token: Option<String>,
        headers: HashMap<HeaderName, HeaderValue>,
    },
    Custom(Arc<dyn McpHttpClient>),
}

#[derive(Clone)]
pub(super) struct Client(Arc<Endpoint>);

#[derive(Debug)]
pub(super) enum Failure {
    Retry,
    Stop(String),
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

impl Client {
    pub(super) fn new(config: &StreamableHttpTransportConfig) -> Result<Self, String> {
        let url = url::Url::parse(&config.url).map_err(|_| "invalid MCP Events endpoint")?;
        if !matches!(url.scheme(), "http" | "https")
            || !url.username().is_empty()
            || url.password().is_some()
            || url.fragment().is_some()
        {
            return Err("invalid MCP Events endpoint".into());
        }
        let transport = if let Some(client) = &config.http_client {
            Transport::Custom(client.clone())
        } else {
            Transport::Static {
                client: reqwest::Client::builder()
                    .redirect(reqwest::redirect::Policy::none())
                    .build()
                    .map_err(|_| "could not build the MCP Events HTTP client")?,
                token: config.bearer_token.clone(),
                headers: config
                    .headers
                    .iter()
                    .filter(|(name, _)| !reserved_header(name))
                    .cloned()
                    .collect(),
            }
        };
        Ok(Self(Arc::new(Endpoint {
            uri: Arc::from(config.url.as_str()),
            transport,
        })))
    }

    pub(super) async fn list(&self) -> Result<Vec<Value>, String> {
        let mut events = Vec::new();
        let mut cursor = None;
        let mut seen = HashSet::new();
        let mut bytes = 0;
        for _ in 0..MAX_PAGES {
            let params = cursor.map_or_else(
                || object([]),
                |cursor| object([("cursor", Value::String(cursor))]),
            );
            let value = self
                .request("events/list", params, HashMap::new())
                .await
                .map_err(|failure| match failure {
                    Failure::Retry => "MCP event catalog temporarily unavailable".into(),
                    Failure::Stop(message) => message,
                })?;
            let page: Page = serde_json::from_value(value)
                .map_err(|_| "invalid events/list result".to_owned())?;
            for event in page.events {
                let Some(schema) = event.get("inputSchema") else {
                    continue;
                };
                if param_headers(schema, &Value::Null).is_err() {
                    tracing::warn!("ignoring an MCP event with invalid routing annotations");
                    continue;
                }
                bytes += event.to_string().len();
                if bytes > MAX_CATALOG_BYTES {
                    return Err("MCP event catalog exceeds the size limit".into());
                }
                events.push(event);
            }
            let Some(next_cursor) = page.next_cursor else {
                return Ok(events);
            };
            bytes += next_cursor.len();
            if bytes > MAX_CATALOG_BYTES {
                return Err("MCP event catalog exceeds the size limit".into());
            }
            if !seen.insert(next_cursor.clone()) {
                return Err("MCP event catalog repeated a pagination cursor".into());
            }
            cursor = Some(next_cursor);
        }
        Err("MCP event catalog exceeds the page limit".into())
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
        let value = self
            .request(
                "events/poll",
                object([
                    ("name", name.into()),
                    ("arguments", arguments.clone()),
                    ("cursor", cursor.into()),
                    ("maxEvents", MAX_EVENTS.into()),
                ]),
                headers,
            )
            .await?;
        if value.to_string().len() > 64 * 1024 {
            return Err(Failure::Stop("MCP event batch exceeds 64 KiB".into()));
        }
        let batch: Batch = serde_json::from_value(value)
            .map_err(|_| Failure::Stop("invalid events/poll result".into()))?;
        if batch.events.len() > MAX_EVENTS
            || batch.events.iter().any(|event| {
                event.get("name").and_then(Value::as_str) != Some(name)
                    || !event["eventId"]
                        .as_str()
                        .is_some_and(|id| !id.is_empty() && id.len() <= 1024)
                    || !event.get("timestamp").is_some_and(Value::is_string)
                    || !event.get("data").is_some_and(Value::is_object)
            })
        {
            return Err(Failure::Stop("invalid events/poll event batch".into()));
        }
        Ok(batch)
    }

    async fn request(
        &self,
        method: &'static str,
        mut params: Value,
        mut routing_headers: HashMap<HeaderName, HeaderValue>,
    ) -> Result<Value, Failure> {
        params["_meta"] = object([(
            "io.modelcontextprotocol/clientCapabilities",
            object([(
                "extensions",
                object([(super::event_search::EXTENSION, object([]))]),
            )]),
        )]);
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
            HeaderValue::from_static("2026-07-28"),
        );
        tokio::time::timeout(REQUEST_TIMEOUT, async {
            let response = match &self.0.transport {
                Transport::Static {
                    client,
                    token,
                    headers,
                } => {
                    let mut headers = headers.clone();
                    headers.extend(routing_headers);
                    client
                        .post_message(self.0.uri.clone(), message, None, token.clone(), headers)
                        .await
                }
                Transport::Custom(client) => {
                    client
                        .post_message(self.0.uri.clone(), message, None, None, routing_headers)
                        .await
                }
            }
            .map_err(transport_failure)?;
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
            result(response, &id)
        })
        .await
        .unwrap_or(Err(Failure::Retry))
    }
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
        StreamableHttpError::AuthRequired(_) | StreamableHttpError::InsufficientScope(_) => {
            Failure::Stop("MCP Events request is not authorized".into())
        }
        StreamableHttpError::HttpStatus(status) if status.status == 429 || status.status >= 500 => {
            Failure::Retry
        }
        StreamableHttpError::Client(error) if error.is_timeout() || error.is_connect() => {
            Failure::Retry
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
                    if kind == Some("integer") && (value.is_i64() || value.is_u64()) =>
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
                        "default" | "const" | "examples" | "enum" => {}
                        "properties" | "$defs" | "definitions" | "dependentSchemas"
                        | "patternProperties" => {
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
                        _ => pending.push((child, None, false, false)),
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
