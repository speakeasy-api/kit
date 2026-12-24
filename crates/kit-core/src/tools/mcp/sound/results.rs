//! Sound resources are private by default. The model receives a managed WAV,
//! local task handles, and selected metadata, never a raw MCP response.
mod media;
mod receipt;

use std::{path::Path, time::Duration};

use agentkit_tools_core::ToolError;
use serde_json::Value;
use tokio::{
    task::spawn_blocking,
    time::{Instant, sleep, timeout_at},
};

use super::{super::object, transport};
use crate::managed_files::FileStore;
use media::Link;
use receipt::Receipts;

const LIST: &str = "sound.list_generations";
const GET: &str = "sound.get_audio_result";
const EXTEND: &str = "sound.extend_audio";
const POLL_LIMIT: Duration = Duration::from_secs(16 * 60);

fn failure(message: &str) -> ToolError {
    ToolError::ExecutionFailed(message.into())
}

fn identifier(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 256
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
}

pub(super) fn adapt_schema(name: &str, schema: &mut Value) {
    if let Some(properties) = schema["properties"].as_object_mut() {
        // A failed submission is never replayed, even via a raw backend ID.
        properties.remove("retry_task_id");
        if name == LIST {
            properties.insert("local_only".into(), object([
                ("type", "boolean".into()),
                ("description", "Return only the last task that needed polling for this account and session. It may already have finished. Do not combine with pagination.".into()),
            ]));
            return;
        }
        let field = match name {
            GET => "task_id",
            EXTEND => "source_state",
            _ => return,
        };
        if properties.contains_key(field) {
            properties.insert(field.into(), object([
                ("type", "string".into()), ("pattern","^sound_[a-f0-9]{64}$".into()),
                ("description", "Use the Sound handle returned in this session, never a path, URL or remote ID.".into())
            ]));
        }
    }
}

async fn lookup(login: &transport::Login, task: &str) -> Result<Value, ToolError> {
    transport::call(login, GET, object([("task_id", task.into())])).await
}

pub(super) async fn invoke(
    login: &transport::Login,
    root: &Path,
    session: &str,
    name: &str,
    mut args: Value,
) -> Result<Value, ToolError> {
    if session.is_empty()
        || args.get("retry_task_id").is_some()
        || (args.get("source_state").is_some() && args.get("voice_id").is_some())
        || (name != GET && args.get("task_id").is_some())
        || (name != EXTEND && args.get("source_state").is_some())
    {
        return Err(ToolError::InvalidInput(
            "Invalid Sound session or private argument".into(),
        ));
    }
    let receipts = Receipts::new(root, session, login.account());
    if let Some(local) = args
        .as_object_mut()
        .and_then(|args| args.remove("local_only"))
    {
        if name != LIST || !local.is_boolean() || (local == true && args != object([])) {
            return Err(ToolError::InvalidInput(
                "Use local_only on sound.list_generations without pagination".into(),
            ));
        }
        if local == true {
            return local_history(receipts).await;
        }
    }
    let field = if name == GET {
        "task_id"
    } else {
        "source_state"
    };
    if name == GET || args.get(field).is_some() {
        let handle = args[field]
            .as_str()
            .ok_or_else(|| ToolError::InvalidInput("Expected a Sound handle".into()))?
            .to_owned();
        let store = receipts.clone();
        let id = spawn_blocking(move || store.load(&handle))
            .await
            .map_err(|_| failure("Cannot open Sound receipt"))??;
        args[field] = if name == GET {
            Value::String(id)
        } else {
            let previous = lookup(login, &id).await?;
            let prior = Reply::parse(&previous);
            Link::continuation(&previous)
                .filter(|_| {
                    prior.status == "completed"
                        && prior.task.as_ref().is_none_or(|task| task == &id)
                })
                .ok_or_else(|| failure("Sound continuation unavailable; no clip submitted"))?
        };
    }
    let task = args["task_id"].as_str().map(str::to_owned);
    let result = transport::call(login, name, args).await?;
    settle(login, root, session, receipts, task, result).await
}

async fn local_history(receipts: Receipts) -> Result<Value, ToolError> {
    let last = spawn_blocking(move || receipts.last_pending())
        .await
        .map_err(|_| failure("Cannot open Sound recovery handle"))??;
    let rows = last
        .into_iter()
        .map(|handle| object([("task_id", handle.into())]))
        .collect();
    Ok(object([
        ("status", "completed".into()),
        ("data", object([("generations", Value::Array(rows))])),
    ]))
}

async fn settle(
    login: &transport::Login,
    root: &Path,
    session: &str,
    receipts: Receipts,
    mut task: Option<String>,
    mut result: Value,
) -> Result<Value, ToolError> {
    let deadline = Instant::now() + POLL_LIMIT;
    let mut checked_unknown = false;
    let mut handle = None;
    loop {
        let reply = Reply::parse(&result);
        if let Some(remote) = reply.task.as_ref() {
            if task.as_ref().is_some_and(|known| known != remote) {
                return Err(failure("Sound returned a different task; do not resubmit"));
            }
            task = Some(remote.clone());
        }
        if handle.is_none()
            && let Some(id) = task.clone()
        {
            let store = receipts.clone();
            let pending = reply.next_check(checked_unknown).is_some();
            handle = Some(
                spawn_blocking(move || {
                    let handle = store.save(&id)?;
                    if pending {
                        store.remember_pending(&handle)?;
                    }
                    Ok::<_, ToolError>(handle)
                })
                .await
                .map_err(|_| failure("Cannot save Sound receipt"))??,
            );
        }
        let Some(wait) = reply.next_check(checked_unknown) else {
            return finish(root, session, receipts, result, reply, handle).await;
        };
        let Some(task) = &task else {
            return Err(failure("Cannot check Sound status; do not resubmit"));
        };
        checked_unknown |= reply.status == "unknown";
        // The caller's cancellation drops both wait and lookup. Only the
        // read-only lookup is repeated, never the quota-consuming submission.
        if wait >= deadline.saturating_duration_since(Instant::now()) {
            return Ok(object([
                ("status", reply.status.into()),
                ("task_id", handle.into()),
                ("retry_after_seconds", wait.as_secs().into()),
            ]));
        }
        sleep(wait).await;
        let Ok(Ok(next)) = timeout_at(deadline, lookup(login, task)).await else {
            return Ok(object([
                ("status", "unknown".into()),
                ("task_id", handle.into()),
                (
                    "message",
                    "Could not check Sound status. Do not resubmit.".into(),
                ),
            ]));
        };
        result = next;
    }
}

struct Reply {
    task: Option<String>,
    status: &'static str,
    wait: Duration,
    metadata: Value,
    quiet: bool,
}

fn texts(result: &Value) -> impl Iterator<Item = &str> {
    result["content"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|b| b["text"].as_str())
}

impl Reply {
    fn parse(result: &Value) -> Self {
        // The hosted service returns both structured results and plain-text
        // receipts ("Task ID: …" with structuredContent: null).
        let metadata = if result["structuredContent"].is_null() {
            texts(result)
                .find_map(|s| serde_json::from_str::<Value>(s).ok())
                .unwrap_or_default()
        } else {
            result["structuredContent"].clone()
        };
        let lines = || texts(result).flat_map(str::lines).map(str::trim);
        let task = metadata["task_id"]
            .as_str()
            .or_else(|| lines().find_map(|s| s.strip_prefix("Task ID:")))
            .map(str::trim)
            .filter(|s| identifier(s))
            .map(str::to_owned);
        let status = metadata["status"]
            .as_str()
            .or_else(|| lines().find_map(|s| s.strip_prefix("Status:")))
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase();
        let error = result["isError"] == true;
        let status = match status.as_str() {
            "moderation_blocked" | "blocked" => "blocked",
            "failed" | "error" | "cancelled" | "canceled" | "expired" => "failed",
            "unconfirmed" => "unconfirmed",
            _ if error => "failed",
            "pending" => "pending",
            "unknown" => "unknown",
            _ => "completed",
        };
        let delay = metadata["retry_after_seconds"]
            .as_u64()
            .or_else(|| metadata["poll_after_seconds"].as_u64())
            .or_else(|| {
                lines().find_map(|s| {
                    s.strip_prefix("Retry after:")?
                        .split_whitespace()
                        .next()?
                        .parse()
                        .ok()
                })
            })
            .unwrap_or(10);
        Self {
            task,
            status,
            wait: Duration::from_secs(delay.max(1)),
            metadata,
            quiet: lines().any(|s| s.contains("long quiet ending")),
        }
    }

    fn next_check(&self, checked_unknown: bool) -> Option<Duration> {
        match self.status {
            "pending" => Some(self.wait),
            "unknown" if !checked_unknown => Some(Duration::ZERO),
            _ => None,
        }
    }
}

async fn finish(
    root: &Path,
    session: &str,
    store: Receipts,
    result: Value,
    reply: Reply,
    handle: Option<String>,
) -> Result<Value, ToolError> {
    let mut out = object([("status", reply.status.into())]);
    if let Some(handle) = &handle {
        out["task_id"] = Value::String(handle.clone());
    }
    if reply.status != "completed" {
        out["message"] = "Do not resubmit this request.".into();
        return Ok(out);
    }
    let data = spawn_blocking(move || metadata(&store, &reply.metadata))
        .await
        .map_err(|_| failure("Cannot read Sound metadata"))??;
    if !data.is_null() {
        out["data"] = data;
    }
    if reply.quiet {
        out["warning"] = "This recording has a long quiet ending.".into();
    }
    let link = Link::wav(&result);
    if handle.is_some() && !matches!(link, Ok(Some(_))) {
        out["status"] = "download_failed".into();
        out["message"] = "No usable WAV. Check Sound history. Do not resubmit.".into();
        return Ok(out);
    }
    if let Some(wav) = link? {
        let files = FileStore::new(root);
        let session = session.to_owned();
        let file = async {
            let bytes = wav.download().await?;
            spawn_blocking(move || {
                let file = files
                    .import_wav(&session, &bytes)
                    .map_err(ToolError::ExecutionFailed)?;
                serde_json::to_value(file).map_err(|_| failure("Cannot return Sound WAV"))
            })
            .await
            .map_err(|_| failure("Could not save Sound WAV"))?
        }
        .await;
        match file {
            Ok(file) => out["file"] = file,
            Err(_) if handle.is_some() => {
                out["status"] = "download_failed".into();
                out["message"] = "Use sound.get_audio_result with task_id to recover the WAV. Do not generate another clip.".into();
            }
            Err(error) => return Err(error),
        }
        if handle.is_some() && Link::continuation(&result).is_some() {
            out["source_state"] = out["task_id"].clone();
        }
    } else if out.get("data").is_none() {
        return Err(failure("Sound returned no usable result; do not resubmit"));
    }
    Ok(out)
}

// Never forward arbitrary result content, resource metadata, or nested File
// references to Runlet. Generation history must use the same local handles.
fn metadata(store: &Receipts, data: &Value) -> Result<Value, ToolError> {
    let mut out = fields(data);
    if data["voice"].is_object() {
        out["voice"] = fields(&data["voice"]);
    }
    for key in ["voices", "generations", "items"] {
        if let Some(entries) = data[key].as_array() {
            if entries.len() > 1000 {
                return Err(failure("Sound returned too many records"));
            }
            let mut rows = Vec::with_capacity(entries.len());
            for entry in entries {
                let mut row = fields(entry);
                if let Some(task) = entry["task_id"].as_str() {
                    row["task_id"] = store.save(task)?.into();
                }
                rows.push(row);
            }
            out[key] = Value::Array(rows);
        }
    }
    if out == object([]) {
        Ok(Value::Null)
    } else {
        Ok(out)
    }
}

fn fields(data: &Value) -> Value {
    let mut out = object([]);
    for key in [
        "voice_id",
        "name",
        "description",
        "profile",
        "language",
        "accent",
        "gender",
        "age",
        "source",
        "total",
        "next_after",
        "next_cursor",
        "created_at",
        "prompt_preview",
        "caption_preview",
        "duration_seconds",
        "seconds",
        "status",
        "preview_text",
    ] {
        if let Some(value) = data.get(key)
            && !value.is_object()
            && !value.is_array()
            && !value.as_str().is_some_and(|s| s.contains("://"))
        {
            out[key] = value.clone();
        }
    }
    out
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
