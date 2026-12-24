//! Only Sound's signed resource links are eligible. Never forward ChatGPT
//! credentials to the storage host, or put request errors (with URLs) in logs.
use std::time::Duration;

use agentkit_tools_core::ToolError;
use serde_json::Value;
use url::Url;

use super::{failure, object};

const MAX_WAV: u64 = 116_000_000;
const MAX_STATE: u64 = 10 * 1024 * 1024;

pub(super) struct Link<'a> {
    url: Url,
    size: u64,
    file_id: &'a str,
}

impl<'a> Link<'a> {
    fn parse(block: &'a Value, limit: u64) -> Option<Self> {
        let file_id = block["uri"].as_str()?.strip_prefix("sediment://")?;
        let size = block["size"].as_u64()?;
        if !super::identifier(file_id) || !(1..=limit).contains(&size) {
            return None;
        }
        let url = Url::parse(block["_meta"]["openai/downloadUrl"].as_str()?).ok()?;
        let shard = url
            .host_str()?
            .strip_prefix("sdmnt")?
            .strip_suffix(".oaiusercontent.com")?;
        if url.scheme() != "https"
            || url.port().is_some()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.fragment().is_some()
            || shard.is_empty()
            || !shard.bytes().all(|b| b.is_ascii_alphanumeric())
        {
            return None;
        }
        Some(Self { url, size, file_id })
    }

    pub(super) fn wav(result: &'a Value) -> Result<Option<Self>, ToolError> {
        resource(result, "audio/wav")
            .map(|b| {
                Self::parse(b, MAX_WAV).ok_or_else(|| failure("Sound returned an invalid WAV link"))
            })
            .transpose()
    }

    // Reuse Sound's original private .dat via Apps SDK provided-file fields.
    // A fresh lookup at extension time avoids retaining expiring signed URLs.
    pub(super) fn continuation(result: &'a Value) -> Option<Value> {
        let state = resource(result, "application/octet-stream")?;
        let name = state["name"].as_str()?;
        if !name.ends_with(".dat") && !name.ends_with(".latents") {
            return None;
        }
        let link = Self::parse(state, MAX_STATE)?;
        Some(object([
            ("file_id", link.file_id.into()),
            ("download_url", link.url.as_str().into()),
        ]))
    }

    pub(super) async fn download(self) -> Result<Vec<u8>, ToolError> {
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .connect_timeout(Duration::from_secs(15))
            .timeout(Duration::from_secs(120))
            .build()
            .map_err(|_| failure("Could not initialize Sound download"))?;
        let response = client
            .get(self.url)
            .send()
            .await
            .map_err(|_| failure("Could not download the Sound WAV"))?;
        read_wav(response, self.size).await
    }
}

pub(super) async fn read_wav(
    mut response: reqwest::Response,
    size: u64,
) -> Result<Vec<u8>, ToolError> {
    if response.status() != reqwest::StatusCode::OK
        || response.content_length().is_some_and(|n| n != size)
    {
        return Err(failure("Invalid Sound download response"));
    }
    let mut data = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| failure("Sound download interrupted"))?
    {
        if (data.len() + chunk.len()) as u64 > size {
            return Err(failure("Sound WAV exceeds its advertised size"));
        }
        data.extend_from_slice(&chunk);
    }
    if data.len() as u64 != size {
        return Err(failure("Incomplete Sound WAV"));
    }
    Ok(data)
}

fn resource<'a>(result: &'a Value, mime: &str) -> Option<&'a Value> {
    result["content"]
        .as_array()?
        .iter()
        .find(|b| b["type"] == "resource_link" && b["mimeType"] == mime)
}
