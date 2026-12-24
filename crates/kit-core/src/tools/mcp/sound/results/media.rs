//! Only Sound's signed resource links are eligible. Never forward ChatGPT
//! credentials to the storage host, or put request errors (with URLs) in logs.
use std::{
    io::{Read as _, Write as _},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use agentkit_tools_core::ToolError;
use serde_json::Value;
use tempfile::{NamedTempFile, TempPath};
use tokio::{io::AsyncWriteExt as _, sync::Semaphore, task::spawn_blocking};
use url::Url;

use super::{failure, object, receipt::Receipts};
use crate::{
    managed_files::{FileReference, FileStore},
    resilient_fs as fs,
};

const MAX_WAV: u64 = 116_000_000;
const MAX_STATE: u64 = 10 * 1024 * 1024;

// Reserve the full WAV byte budget even for an untyped or unsized response.
// Only one download/import can be live per process, including any blocking
// work still running after its caller dropped. This also coalesces concurrent
// reopenings: the next caller checks the cache after publication, never before.
static INGEST: Semaphore = Semaphore::const_new(1);

pub(super) struct Link<'a> {
    url: Url,
    size: Option<u64>,
    file_id: &'a str,
}

fn resources(result: &Value) -> impl Iterator<Item = &Value> {
    result["content"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|b| b["type"] == "resource_link")
}

fn matches_type(block: &Value, mime: &str) -> bool {
    block["mimeType"]
        .as_str()
        .and_then(|m| m.split(';').next())
        .is_some_and(|m| m.trim().eq_ignore_ascii_case(mime))
}

fn extension(block: &Value) -> Option<&str> {
    block["name"].as_str()?.rsplit_once('.').map(|(_, ext)| ext)
}

impl<'a> Link<'a> {
    fn parse(block: &'a Value, limit: u64) -> Option<Self> {
        let file_id = block["uri"].as_str()?.strip_prefix("sediment://")?;
        let size = match block.get("size") {
            Some(value) => Some(value.as_u64().filter(|n| (1..=limit).contains(n))?),
            None => None,
        };
        if !super::identifier(file_id) {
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
        let mut invalid = false;
        for block in resources(result) {
            let wav_name = extension(block).is_some_and(|ext| ext.eq_ignore_ascii_case("wav"));
            if !matches_type(block, "audio/wav") && !(block.get("mimeType").is_none() && wav_name) {
                continue;
            }
            // The name is never used as a path. Validate the actual RIFF
            // stream during import, even if the declared MIME type matches.
            if (wav_name || extension(block).is_none())
                && let Some(link) = Self::parse(block, MAX_WAV)
            {
                return Ok(Some(link));
            }
            invalid = true;
        }
        if invalid {
            return Err(failure("Sound returned an invalid WAV link"));
        }
        Ok(None)
    }

    // No local decoder for private continuation data: require both type and
    // size rather than inferring that an arbitrary binary attachment is state.
    pub(super) fn continuation(result: &'a Value) -> Option<Value> {
        resources(result).find_map(|state| {
            if !matches_type(state, "application/octet-stream")
                || !matches!(extension(state)?, "dat" | "latents")
            {
                return None;
            }
            let link = Self::parse(state, MAX_STATE)?;
            link.size?;
            Some(object([
                ("file_id", link.file_id.into()),
                ("download_url", link.url.as_str().into()),
            ]))
        })
    }

    async fn download(self) -> Result<TempPath, ToolError> {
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
        stage(response, self.size).await
    }
}

async fn stage(mut response: reqwest::Response, size: Option<u64>) -> Result<TempPath, ToolError> {
    let limit = size.unwrap_or(MAX_WAV).min(MAX_WAV);
    if response.status() != reqwest::StatusCode::OK
        || response
            .content_length()
            .is_some_and(|n| n > limit || size.is_some_and(|s| s != n))
    {
        return Err(failure("Invalid Sound download response"));
    }
    let (file, path) = spawn_blocking(NamedTempFile::new)
        .await
        .map_err(|_| failure("Sound staging worker failed"))?
        .map_err(|_| failure("Could not stage Sound WAV"))?
        .into_parts();
    let mut file = tokio::fs::File::from_std(file);
    let mut total = 0;
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| failure("Sound download interrupted"))?
    {
        total += chunk.len() as u64;
        if total > limit {
            return Err(failure("Sound WAV exceeds its size limit"));
        }
        file.write_all(&chunk)
            .await
            .map_err(|_| failure("Could not stage Sound WAV"))?;
    }
    if total == 0 || size.is_some_and(|s| s != total) {
        return Err(failure("Incomplete Sound WAV"));
    }
    file.flush()
        .await
        .map_err(|_| failure("Could not flush Sound WAV"))?;
    Ok(path)
}

// The cache stores only an ordinary managed File descriptor, never a remote
// URL or raw task ID. Refreshed signed links retain the same resource ID.
struct CachedClip {
    directory: PathBuf,
    key: String,
    session: String,
    store: FileStore,
}

impl CachedClip {
    fn new(
        root: &Path,
        session: &str,
        account: &str,
        handle: Option<&str>,
        resource: &str,
    ) -> Self {
        let scope = Receipts::new(root, session, account);
        let key = blake3::Hasher::new()
            .update(handle.unwrap_or_default().as_bytes())
            .update(&[0])
            .update(resource.as_bytes())
            .finalize();
        Self {
            directory: scope.directory.join("clips"),
            key: key.to_hex().to_string(),
            session: session.into(),
            store: FileStore::new(root),
        }
    }

    fn reopen(&self, size: Option<u64>) -> Result<Option<Value>, ToolError> {
        let unreadable = || failure("Cannot read cached Sound WAV reference");
        if !fs::try_exists(self.directory.join(&self.key)).map_err(|_| unreadable())? {
            return Ok(None);
        }
        let file =
            fs::open_beneath(&self.directory, Path::new(&self.key)).map_err(|_| unreadable())?;
        let mut bytes = Vec::new();
        file.take(8193)
            .read_to_end(&mut bytes)
            .map_err(|_| unreadable())?;
        if bytes.len() > 8192 {
            return Err(unreadable());
        }
        let reference: FileReference = serde_json::from_slice(&bytes).map_err(|_| unreadable())?;
        let value = serde_json::to_value(&reference).map_err(|_| unreadable())?;
        if size.is_some_and(|n| value["size_bytes"] != n) {
            return Err(failure(
                "Sound returned conflicting lengths for the same resource",
            ));
        }
        // A repair failure is not a cache miss. Keep the original locator so
        // fixing a local permissions or disk issue does not cost a new import.
        self.store
            .verify_wav(&self.session, &reference)
            .map_err(ToolError::ExecutionFailed)?;
        Ok(Some(value))
    }

    fn publish(&self, path: &Path, cancelled: &AtomicBool) -> Result<Value, ToolError> {
        fs::create_private_dir_all(&self.directory)
            .and_then(|()| fs::require_disk(&self.directory))
            .map_err(|_| failure("Could not create Sound cache"))?;
        let failed = || failure("Could not save Sound WAV locator");
        // Reserve storage for the small locator before committing the WAV.
        let mut staged = NamedTempFile::new_in(&self.directory).map_err(|_| failed())?;
        let file = self
            .store
            .import_staged_wav(&self.session, path, cancelled)
            .map_err(ToolError::ExecutionFailed)?;
        // Once the snapshot commits, finish publishing its locator even if
        // cancelled. Recovery can then return the already committed file.
        let value = serde_json::to_value(&file.reference).map_err(|_| failed())?;
        serde_json::to_writer(&mut staged, &value).map_err(|_| failed())?;
        staged.flush().map_err(|_| failed())?;
        staged.as_file().sync_all().map_err(|_| failed())?;
        if let Err(err) = staged.persist_noclobber(self.directory.join(&self.key)) {
            // A different process can win after our cache check. Drop the
            // pending pair and return only the verified winning locator.
            if err.error.kind() == std::io::ErrorKind::AlreadyExists {
                return self
                    .reopen(value["size_bytes"].as_u64())?
                    .ok_or_else(failed);
            }
            return Err(failed());
        }
        // The locator is visible now. Even if the directory sync fails, it
        // must continue to point at a valid, recoverable file pair.
        file.commit();
        fs::sync_directory(&self.directory).map_err(|_| failed())?;
        Ok(value)
    }
}

struct CancelOnDrop(Arc<AtomicBool>);
impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

pub(super) async fn deliver(
    wav: Link<'_>,
    root: &Path,
    session: &str,
    account: &str,
    handle: Option<&str>,
) -> Result<Value, ToolError> {
    let permit = INGEST
        .acquire()
        .await
        .map_err(|_| failure("Sound imports unavailable"))?;
    let clip = CachedClip::new(root, session, account, handle, wav.file_id);
    let size = wav.size;
    let (permit, clip, hit) = spawn_blocking(move || {
        let hit = clip.reopen(size);
        (permit, clip, hit)
    })
    .await
    .map_err(|_| failure("Sound cache worker failed"))?;
    if let Some(value) = hit? {
        return Ok(value);
    }
    let path = wav.download().await?;
    let guard = CancelOnDrop(Arc::new(AtomicBool::new(false)));
    let cancelled = Arc::clone(&guard.0);
    spawn_blocking(move || {
        let _permit = permit;
        clip.publish(&path, &cancelled)
    })
    .await
    .map_err(|_| failure("Sound import worker failed"))?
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
