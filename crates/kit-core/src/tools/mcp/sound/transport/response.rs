//! Incremental SSE decoding. Count every response byte, including comments and
//! pings, against the caller's aggregate budget. Never wait for end-of-stream
//! once the matching RPC response arrives.
use super::{RequestError, Response, Session, failure, header, object};
use serde_json::Value;

impl Session<'_> {
    pub(super) async fn read_result(
        &self,
        mut response: Response,
        id: u64,
        remaining: &mut usize,
    ) -> Result<Value, RequestError> {
        let mime = response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|h| h.to_str().ok())
            .and_then(|v| v.split(';').next())
            .map(str::trim)
            .unwrap_or_default();
        let stream = mime.eq_ignore_ascii_case("text/event-stream");
        if !stream && !mime.eq_ignore_ascii_case("application/json") {
            return Err(failure("Unexpected Sound response type").into());
        }
        let mut body = Vec::new();
        let mut event = Vec::new();
        let mut first = true;
        let mut cr = false;
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| RequestError::Transient("Sound response interrupted"))?
        {
            *remaining = remaining
                .checked_sub(chunk.len())
                .ok_or_else(|| failure("Sound response too large"))?;
            if !stream {
                body.extend_from_slice(&chunk);
                continue;
            }
            for &byte in &chunk {
                if std::mem::take(&mut cr) && byte == b'\n' {
                    continue;
                }
                if !matches!(byte, b'\n' | b'\r') {
                    body.push(byte);
                    continue;
                }
                cr = byte == b'\r';
                let line = if std::mem::take(&mut first) {
                    body.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&body)
                } else {
                    &body
                };
                if line.is_empty() {
                    if !event.iter().all(u8::is_ascii_whitespace)
                        && let Some(result) = self.parse_message(&event, id).await?
                    {
                        return Ok(result);
                    }
                    event.clear();
                } else if let Some(data) = line.strip_prefix(b"data:") {
                    event.extend_from_slice(data.strip_prefix(b" ").unwrap_or(data));
                    event.push(b'\n');
                } else if line == b"data" {
                    event.push(b'\n');
                }
                body.clear();
            }
        }
        if !stream && let Some(result) = self.parse_message(&body, id).await? {
            return Ok(result);
        }
        Err(RequestError::Transient("Missing Sound response"))
    }

    pub(super) async fn parse_message(
        &self,
        bytes: &[u8],
        id: u64,
    ) -> Result<Option<Value>, RequestError> {
        let mut message: Value =
            serde_json::from_slice(bytes).map_err(|_| failure("Invalid Sound response"))?;
        if message["jsonrpc"] != "2.0" {
            return Err(failure("Invalid Sound JSON-RPC version").into());
        }
        if let Some(method) = message.get("method") {
            let is_ping = method == "ping";
            // Request IDs are independent in each direction. A server ping
            // may use the very same ID as the outstanding tool call.
            if message["id"].is_string() || message["id"].is_number() {
                let mut reply = object([("jsonrpc", "2.0".into()), ("id", message["id"].take())]);
                if is_ping {
                    reply["result"] = object([]);
                } else {
                    reply["error"] = object([
                        ("code", (-32601).into()),
                        ("message", "Method not found".into()),
                    ]);
                }
                self.post(&reply, false).await?;
            }
            return Ok(None);
        }
        if message["id"].as_u64() != Some(id) {
            return Ok(None);
        }
        if message.get("error").is_some() || !message["result"].is_object() {
            return Err(failure("Sound MCP request failed").into());
        }
        Ok(Some(message["result"].take()))
    }
}
