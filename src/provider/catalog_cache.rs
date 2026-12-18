//! Persistent, credential-scoped disk cache for provider model catalogs.
//!
//! Entries are stored privately under `~/.kit/model-catalog-cache/v1/` keyed by
//! a BLAKE3 digest of the provider, endpoint URL, and credential scope so
//! separate accounts never share cached catalogs. Test builds and loopback
//! endpoints bypass the disk cache to keep test runs deterministic.

use std::{
    fs,
    io::Write as _,
    path::PathBuf,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use serde::{Deserialize, Serialize, de::DeserializeOwned};

const FRESH_TTL: Duration = Duration::from_secs(15 * 60);
const STALE_TTL: Duration = Duration::from_secs(24 * 60 * 60);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CacheFreshness {
    Fresh,
    Stale,
}

#[derive(Serialize, Deserialize)]
struct Envelope<T> {
    cached_at_secs: u64,
    value: T,
}

fn cache_dir() -> Option<PathBuf> {
    if cfg!(test) {
        return None;
    }
    let home = std::env::var_os("HOME").filter(|value| !value.is_empty())?;
    Some(
        PathBuf::from(home)
            .join(".kit")
            .join("model-catalog-cache")
            .join("v1"),
    )
}

pub(super) fn is_loopback_url(url: &str) -> bool {
    let Ok(parsed) = reqwest::Url::parse(url) else {
        return true;
    };
    matches!(
        parsed.host_str(),
        Some("localhost" | "127.0.0.1" | "::1" | "[::1]")
    )
}

pub(super) fn cache_key(parts: &[&[u8]]) -> String {
    let mut hasher = blake3::Hasher::new();
    for part in parts {
        hasher.update(&(part.len() as u64).to_le_bytes());
        hasher.update(part);
    }
    hasher.finalize().to_hex().to_string()
}

fn entry_path(key: &str) -> Option<PathBuf> {
    Some(cache_dir()?.join(format!("{key}.json")))
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_secs())
}

pub(super) fn load<T: DeserializeOwned>(url: &str, key: &str) -> Option<(T, CacheFreshness)> {
    if is_loopback_url(url) {
        return None;
    }
    let path = entry_path(key)?;
    let bytes = fs::read(&path).ok()?;
    let envelope: Envelope<T> = serde_json::from_slice(&bytes).ok()?;
    let age = now_secs().saturating_sub(envelope.cached_at_secs);
    if age <= FRESH_TTL.as_secs() {
        Some((envelope.value, CacheFreshness::Fresh))
    } else if age <= STALE_TTL.as_secs() {
        Some((envelope.value, CacheFreshness::Stale))
    } else {
        None
    }
}

pub(super) fn store<T: Serialize>(url: &str, key: &str, value: &T) {
    if is_loopback_url(url) {
        return;
    }
    let Some(path) = entry_path(key) else {
        return;
    };
    let Some(dir) = path.parent() else {
        return;
    };
    if create_private_dir(dir).is_err() {
        return;
    }
    let envelope = Envelope {
        cached_at_secs: now_secs(),
        value,
    };
    let Ok(bytes) = serde_json::to_vec(&envelope) else {
        return;
    };
    let mut random = [0u8; 8];
    let suffix = if getrandom::fill(&mut random).is_ok() {
        random.iter().map(|b| format!("{b:02x}")).collect()
    } else {
        format!("{}", std::process::id())
    };
    let tmp = dir.join(format!(".{key}.{suffix}.tmp"));
    let write_result = (|| -> std::io::Result<()> {
        let mut options = fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;
            options.mode(0o600);
        }
        let mut file = options.open(&tmp)?;
        file.write_all(&bytes)?;
        Ok(())
    })();
    if write_result.is_ok() {
        if fs::rename(&tmp, &path).is_err() {
            let _ = fs::remove_file(&tmp);
        }
    } else {
        let _ = fs::remove_file(&tmp);
    }
}

fn create_private_dir(path: &std::path::Path) -> std::io::Result<()> {
    if path.is_dir() {
        return Ok(());
    }
    fs::create_dir_all(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o700));
    }
    Ok(())
}
