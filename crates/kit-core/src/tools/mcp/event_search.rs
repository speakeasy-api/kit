//! SEP-3415 discovery results are descriptors, never executable MCP tools.
use std::time::Duration;

use super::object;
use futures_util::{StreamExt, stream};
use serde_json::Value;

use super::{McpRuntime, PreparedQuery, PreparedText, SEARCH_RESULT_BYTE_CAP, SEARCH_RESULT_LIMIT};

pub(super) const EXTENSION: &str = "io.modelcontextprotocol/events";
const MAX_IN_FLIGHT: usize = 8;
const MAX_SERVERS: usize = 32;
const TIME_BUDGET: Duration = Duration::from_secs(2);

#[derive(Default)]
pub(super) struct Matches {
    events: Vec<(usize, Value)>,
    incomplete: bool,
}

pub(super) async fn discover(
    runtime: &McpRuntime,
    query: &PreparedQuery,
    servers: Vec<String>,
) -> Matches {
    let mut matches = Matches {
        incomplete: servers.len() > MAX_SERVERS,
        ..Matches::default()
    };
    let mut pending = stream::iter(servers.into_iter().take(MAX_SERVERS))
        .map(|server| async move {
            let descriptors = runtime.list_events(&server).await;
            (server, descriptors)
        })
        .buffer_unordered(MAX_IN_FLIGHT);
    let deadline = tokio::time::Instant::now() + TIME_BUDGET;
    loop {
        match tokio::time::timeout_at(deadline, pending.next()).await {
            Ok(Some((server, Ok(descriptors)))) => {
                matches.events.extend(
                    descriptors
                        .into_iter()
                        .filter_map(|entry| project(query, &server, entry)),
                );
            }
            Ok(Some((_, Err(_)))) => matches.incomplete = true,
            Ok(None) => break,
            Err(_) => {
                matches.incomplete = true;
                break;
            }
        }
    }
    matches
}

fn project(query: &PreparedQuery, server: &str, mut entry: Value) -> Option<(usize, Value)> {
    let fields = entry.as_object_mut()?;
    let name = fields.get("name")?.as_str()?;
    let description = fields.get("description").and_then(Value::as_str);
    let title = fields.get("title").and_then(Value::as_str);
    let event_name = PreparedText::new(name);
    let context = PreparedText::new(&format!(
        "{server} {} {}",
        title.unwrap_or_default(),
        description.unwrap_or_default()
    ));
    let name_hits = query
        .tokens
        .iter()
        .filter(|(term, _)| {
            event_name
                .tokens()
                .any(|token| token.starts_with(term.as_str()))
        })
        .count();
    let context_hits = query
        .tokens
        .iter()
        .filter(|(term, _)| {
            context
                .tokens()
                .any(|token| token.starts_with(term.as_str()))
        })
        .count();
    if name_hits == 0 && context_hits < query.tokens.len() {
        return None;
    }
    let score = usize::from(event_name.normalized == query.normalized) * 1000
        + name_hits * 10
        + context_hits;
    let mut result = object([("server", server.into()), ("name", name.into())]);
    for field in [
        "title",
        "description",
        "inputSchema",
        "payloadSchema",
        "delivery",
    ] {
        if let Some(value) = fields.remove(field) {
            result[field] = value;
        }
    }
    Some((score, result))
}

impl Matches {
    pub(super) fn incomplete() -> Self {
        Self {
            incomplete: true,
            ..Self::default()
        }
    }

    pub(super) fn append(mut self, mut response: Value) -> Value {
        if self.events.is_empty() && !self.incomplete {
            return response;
        }
        self.events
            .sort_by(|(left_score, left), (right_score, right)| {
                right_score
                    .cmp(left_score)
                    .then_with(|| left["server"].as_str().cmp(&right["server"].as_str()))
                    .then_with(|| left["name"].as_str().cmp(&right["name"].as_str()))
            });
        let total = self.events.len();
        // Keep existing tool matches and event schemas intact. Budget for the
        // empty array and the longer boolean spelling before admitting entries.
        response["events"] = Value::Array(Vec::new());
        response["events_truncated"] = Value::Bool(false);
        let Some(mut remaining) =
            crate::compose_output::value_json_bytes_within(&response, SEARCH_RESULT_BYTE_CAP)
                .map(|encoded_len| SEARCH_RESULT_BYTE_CAP - encoded_len)
        else {
            if let Some(object) = response.as_object_mut() {
                object.remove("events");
                object.remove("events_truncated");
                object.insert("truncated".into(), Value::Bool(true));
            }
            return response;
        };
        let mut events = Vec::new();
        for (_, event) in self.events {
            if events.len() == SEARCH_RESULT_LIMIT {
                break;
            }
            let comma = usize::from(!events.is_empty());
            if let Some(limit) = remaining.checked_sub(comma)
                && let Some(encoded_len) =
                    crate::compose_output::value_json_bytes_within(&event, limit)
            {
                remaining -= encoded_len + comma;
                events.push(event);
            }
        }
        response["events_truncated"] = Value::Bool(self.incomplete || events.len() < total);
        response["events"] = Value::Array(events);
        response
    }
}

pub(super) fn result_schema() -> Value {
    object([
        ("type", "array".into()),
        ("maxItems", SEARCH_RESULT_LIMIT.into()),
        (
            "items",
            object([
                ("type", "object".into()),
                (
                    "properties",
                    object([
                        ("server", object([("type", "string".into())])),
                        ("name", object([("type", "string".into())])),
                        ("title", object([("type", "string".into())])),
                        ("description", object([("type", "string".into())])),
                        ("inputSchema", object([])),
                        ("payloadSchema", object([])),
                        (
                            "delivery",
                            object([
                                ("type", "array".into()),
                                ("items", object([("type", "string".into())])),
                            ]),
                        ),
                    ]),
                ),
                (
                    "required",
                    Value::Array(vec!["server".into(), "name".into()]),
                ),
            ]),
        ),
    ])
}
