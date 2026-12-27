//! Persistent, credential-scoped disk cache for provider model catalogs.
//!
//! Entries are stored privately under `~/.kit/model-catalog-cache/v1/` keyed by
//! a BLAKE3 digest of the provider, endpoint URL, and credential scope so
//! separate accounts never share cached catalogs. Test builds and loopback
//! endpoints bypass the disk cache to keep test runs deterministic.

use std::{
    fs,
    io::{Read as _, Write as _},
    path::{Path, PathBuf},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use serde::{Deserialize, Serialize, de::DeserializeOwned};

pub(super) const FRESH_TTL: Duration = Duration::from_secs(15 * 60);
pub(super) const STALE_TTL: Duration = Duration::from_secs(24 * 60 * 60);
const MAX_FUTURE_SKEW_SECS: u64 = 5 * 60;
const MAX_CACHE_ENTRY_BYTES: u64 = 4 * 1024 * 1024;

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
    match parsed.host() {
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => {
            ip.is_loopback() || ip.to_ipv4_mapped().is_some_and(|v4| v4.is_loopback())
        }
        Some(url::Host::Domain(domain)) => {
            let trimmed = domain.trim_end_matches('.');
            trimmed.eq_ignore_ascii_case("localhost")
                || trimmed
                    .rsplit_once('.')
                    .is_some_and(|(_, tld)| tld.eq_ignore_ascii_case("localhost"))
        }
        None => true,
    }
}

pub(super) fn cache_key(parts: &[&[u8]]) -> String {
    let mut hasher = blake3::Hasher::new();
    for part in parts {
        hasher.update(&(part.len() as u64).to_le_bytes());
        hasher.update(part);
    }
    hasher.finalize().to_hex().to_string()
}

pub(super) fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_secs())
}

pub(super) fn classify_timestamp(cached_at_secs: u64, now_secs: u64) -> Option<CacheFreshness> {
    if cached_at_secs > now_secs.saturating_add(MAX_FUTURE_SKEW_SECS) {
        return None;
    }
    let age = now_secs.saturating_sub(cached_at_secs);
    if age <= FRESH_TTL.as_secs() {
        Some(CacheFreshness::Fresh)
    } else if age <= STALE_TTL.as_secs() {
        Some(CacheFreshness::Stale)
    } else {
        None
    }
}

#[cfg(unix)]
fn is_private_dir_owned(path: &Path) -> bool {
    use std::os::unix::fs::MetadataExt as _;
    let Ok(meta) = fs::symlink_metadata(path) else {
        return false;
    };
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return false;
    }
    // SAFETY: geteuid is a thread-safe POSIX syscall with no preconditions.
    let euid = unsafe { libc::geteuid() };
    meta.uid() == euid && (meta.mode() & 0o077) == 0
}

#[cfg(not(unix))]
fn is_private_dir_owned(path: &Path) -> bool {
    fs::symlink_metadata(path).is_ok_and(|meta| !meta.file_type().is_symlink() && meta.is_dir())
}

fn verify_cache_dir_chain(dir: &Path) -> bool {
    if !is_private_dir_owned(dir) {
        return false;
    }
    dir.parent().is_some_and(is_private_dir_owned)
}

fn read_verified_entry(dir: &Path, key: &str) -> Option<Vec<u8>> {
    if !verify_cache_dir_chain(dir) {
        return None;
    }
    let path = dir.join(format!("{key}.json"));
    let mut options = fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        options.custom_flags(libc::O_NOFOLLOW);
    }
    let file = options.open(&path).ok()?;
    let meta = file.metadata().ok()?;
    if !meta.is_file() || meta.len() > MAX_CACHE_ENTRY_BYTES {
        return None;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;
        // SAFETY: geteuid is a thread-safe POSIX syscall with no preconditions.
        let euid = unsafe { libc::geteuid() };
        if meta.uid() != euid || (meta.mode() & 0o077) != 0 || meta.nlink() != 1 {
            return None;
        }
    }
    let mut bytes = Vec::new();
    file.take(MAX_CACHE_ENTRY_BYTES.saturating_add(1))
        .read_to_end(&mut bytes)
        .ok()?;
    if (bytes.len() as u64) > MAX_CACHE_ENTRY_BYTES {
        return None;
    }
    Some(bytes)
}

pub(super) fn load<T: DeserializeOwned>(url: &str, key: &str) -> Option<(T, CacheFreshness)> {
    load_with_timestamp(url, key).map(|(value, freshness, _)| (value, freshness))
}

pub(super) fn load_with_timestamp<T: DeserializeOwned>(
    url: &str,
    key: &str,
) -> Option<(T, CacheFreshness, u64)> {
    if is_loopback_url(url) {
        return None;
    }
    let dir = cache_dir()?;
    load_from_dir_with_timestamp(&dir, key, now_secs())
}

#[cfg(test)]
fn load_from_dir<T: DeserializeOwned>(
    dir: &Path,
    key: &str,
    now: u64,
) -> Option<(T, CacheFreshness)> {
    load_from_dir_with_timestamp(dir, key, now).map(|(value, freshness, _)| (value, freshness))
}

fn load_from_dir_with_timestamp<T: DeserializeOwned>(
    dir: &Path,
    key: &str,
    now: u64,
) -> Option<(T, CacheFreshness, u64)> {
    let bytes = read_verified_entry(dir, key)?;
    let envelope: Envelope<T> = serde_json::from_slice(&bytes).ok()?;
    let freshness = classify_timestamp(envelope.cached_at_secs, now)?;
    Some((envelope.value, freshness, envelope.cached_at_secs))
}

pub(super) fn store<T: Serialize>(url: &str, key: &str, value: &T) {
    if is_loopback_url(url) {
        return;
    }
    let Some(dir) = cache_dir() else {
        return;
    };
    store_in_dir(&dir, key, value);
}

fn store_in_dir<T: Serialize>(dir: &Path, key: &str, value: &T) {
    if ensure_private_cache_dir_chain(dir).is_err() || !verify_cache_dir_chain(dir) {
        return;
    }
    let path = dir.join(format!("{key}.json"));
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

fn ensure_private_dir(path: &Path) -> std::io::Result<()> {
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt as _;
        builder.mode(0o700);
    }
    match builder.create(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
        Err(error) => Err(error),
    }
}

fn ensure_private_cache_dir_chain(dir: &Path) -> std::io::Result<()> {
    let Some(parent) = dir.parent() else {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "cache directory has no parent",
        ));
    };
    if let Some(grandparent) = parent.parent() {
        fs::create_dir_all(grandparent)?;
    }
    ensure_private_dir(parent)?;
    ensure_private_dir(dir)?;
    Ok(())
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
mod tests {
    use super::*;

    #[test]
    fn loopback_urls_cover_all_forms() {
        for host in [
            "127.0.0.1",
            "127.0.0.2",
            "127.255.255.254",
            "[::1]",
            "[::ffff:127.0.0.1]",
            "localhost",
            "LOCALHOST",
            "localhost.",
            "api.localhost",
            "api.localhost.",
        ] {
            assert!(
                is_loopback_url(&format!("http://{host}:8080/models")),
                "expected loopback for {host}"
            );
        }
        for url in [
            "https://api.anthropic.com/v1/models",
            "https://openrouter.ai/api/v1/models",
            "https://192.0.2.1/models",
        ] {
            assert!(!is_loopback_url(url), "expected non-loopback for {url}");
        }
    }

    #[test]
    fn far_future_timestamps_are_rejected() {
        let now = 10_000;
        assert_eq!(classify_timestamp(now, now), Some(CacheFreshness::Fresh));
        assert_eq!(
            classify_timestamp(now + MAX_FUTURE_SKEW_SECS, now),
            Some(CacheFreshness::Fresh)
        );
        assert_eq!(
            classify_timestamp(now + MAX_FUTURE_SKEW_SECS + 1, now),
            None
        );
        assert_eq!(classify_timestamp(now + 7 * 24 * 60 * 60, now), None);
    }

    #[cfg(unix)]
    #[test]
    fn permissive_cache_directory_is_rejected() {
        use std::os::unix::fs::PermissionsExt as _;
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path().join("cache").join("v1");
        store_in_dir(&dir, "k1", &vec!["m1".to_string()]);
        let loaded: Option<(Vec<String>, CacheFreshness)> = load_from_dir(&dir, "k1", now_secs());
        assert!(loaded.is_some());

        fs::set_permissions(&dir, fs::Permissions::from_mode(0o777)).unwrap();
        let rejected: Option<(Vec<String>, CacheFreshness)> = load_from_dir(&dir, "k1", now_secs());
        assert!(rejected.is_none());
    }
}
