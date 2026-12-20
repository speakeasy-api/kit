//! Runtime-scoped, trust-aware `reqwest::Client` caching for stateless transports.
//!
//! Sharing a `reqwest::Client` avoids repeatedly loading OS TLS root stores and
//! preserves HTTP/2 connection pooling within an active Tokio runtime. Caching
//! is keyed by the owning `tokio::runtime::Id` so Hyper's idle pool cleanup task
//! is never orphaned across runtime lifetimes, and on Linux it tracks system CA
//! trust paths so rotated or removed roots take effect without a restart.

use std::sync::Mutex;

struct CachedClient {
    runtime_id: tokio::runtime::Id,
    #[cfg(target_os = "linux")]
    trust_signature: blake3::Hash,
    #[cfg(target_os = "linux")]
    cert_file_env: Option<std::ffi::OsString>,
    #[cfg(target_os = "linux")]
    cert_dir_env: Option<std::ffi::OsString>,
    #[cfg(target_os = "linux")]
    trust_checked_at: std::time::Instant,
    client: reqwest::Client,
}

/// Process-level cache holding at most one runtime-scoped `reqwest::Client`.
pub(crate) struct SharedHttpClient {
    // Leaf lock guarding purely derived client state; never held across
    // `reqwest::ClientBuilder::build`, filesystem I/O, or `.await`.
    cached: Mutex<Option<CachedClient>>,
}

impl SharedHttpClient {
    pub(crate) const fn new() -> Self {
        Self {
            cached: Mutex::new(None),
        }
    }

    fn try_get_cached(&self, runtime_id: tokio::runtime::Id) -> Option<reqwest::Client> {
        #[cfg(target_os = "linux")]
        let (cert_file_env, cert_dir_env) = (
            std::env::var_os("SSL_CERT_FILE"),
            std::env::var_os("SSL_CERT_DIR"),
        );
        let guard = match self.cached.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        let cached = guard.as_ref()?;
        if cached.runtime_id != runtime_id {
            return None;
        }
        #[cfg(target_os = "linux")]
        if cached.cert_file_env != cert_file_env
            || cached.cert_dir_env != cert_dir_env
            || cached.trust_checked_at.elapsed() >= TRUST_RECHECK_INTERVAL
        {
            return None;
        }
        Some(cached.client.clone())
    }

    pub(crate) async fn get_or_try_init_async<E: Send + 'static>(
        &'static self,
        build: fn() -> Result<reqwest::Client, E>,
    ) -> Result<reqwest::Client, E> {
        let Some(runtime_id) = tokio::runtime::Handle::try_current()
            .ok()
            .map(|handle| handle.id())
        else {
            return build();
        };
        if let Some(client) = self.try_get_cached(runtime_id) {
            return Ok(client);
        }
        // Offload cold OS TLS root loading and Linux CA trust directory scans
        // so async reactor workers never stall on filesystem I/O.
        tokio::task::spawn_blocking(move || self.get_or_try_init(build))
            .await
            .unwrap_or_else(|_| build())
    }

    pub(crate) fn get_or_try_init<E>(
        &self,
        build: impl FnOnce() -> Result<reqwest::Client, E>,
    ) -> Result<reqwest::Client, E> {
        let Some(runtime_id) = tokio::runtime::Handle::try_current()
            .ok()
            .map(|handle| handle.id())
        else {
            return build();
        };

        if let Some(client) = self.try_get_cached(runtime_id) {
            return Ok(client);
        }

        #[cfg(target_os = "linux")]
        let (cert_file_env, cert_dir_env, trust_signature) = {
            let cert_file_env = std::env::var_os("SSL_CERT_FILE");
            let cert_dir_env = std::env::var_os("SSL_CERT_DIR");
            let Some(sig) = linux_trust_roots_signature_with_env(
                cert_file_env.as_deref(),
                cert_dir_env.as_deref(),
            ) else {
                return build();
            };
            (cert_file_env, cert_dir_env, sig)
        };

        {
            let mut guard = match self.cached.lock() {
                Ok(guard) => guard,
                Err(poisoned) => poisoned.into_inner(),
            };
            if let Some(cached) = guard.as_mut()
                && cached.runtime_id == runtime_id
                && {
                    #[cfg(target_os = "linux")]
                    {
                        cached.trust_signature == trust_signature
                    }
                    #[cfg(not(target_os = "linux"))]
                    {
                        true
                    }
                }
            {
                #[cfg(target_os = "linux")]
                {
                    cached.cert_file_env = cert_file_env;
                    cached.cert_dir_env = cert_dir_env;
                    cached.trust_checked_at = std::time::Instant::now();
                }
                return Ok(cached.client.clone());
            }
        }

        let client = build()?;

        #[cfg(target_os = "linux")]
        let publish = {
            let current_file = std::env::var_os("SSL_CERT_FILE");
            let current_dir = std::env::var_os("SSL_CERT_DIR");
            current_file == cert_file_env
                && current_dir == cert_dir_env
                && linux_trust_roots_signature_with_env(
                    current_file.as_deref(),
                    current_dir.as_deref(),
                ) == Some(trust_signature)
        };
        #[cfg(not(target_os = "linux"))]
        let publish = true;

        if publish {
            let mut guard = match self.cached.lock() {
                Ok(guard) => guard,
                Err(poisoned) => poisoned.into_inner(),
            };
            *guard = Some(CachedClient {
                runtime_id,
                #[cfg(target_os = "linux")]
                trust_signature,
                #[cfg(target_os = "linux")]
                cert_file_env,
                #[cfg(target_os = "linux")]
                cert_dir_env,
                #[cfg(target_os = "linux")]
                trust_checked_at: std::time::Instant::now(),
                client: client.clone(),
            });
        }
        Ok(client)
    }
}

#[cfg(target_os = "linux")]
const TRUST_RACY_CLEAN_WINDOW: std::time::Duration = std::time::Duration::from_secs(2);
#[cfg(target_os = "linux")]
const TRUST_RECHECK_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);

#[cfg(target_os = "linux")]
const LINUX_TRUST_PATHS: &[&str] = &[
    // Complete Linux `CERTIFICATE_FILE_NAMES` from pinned `openssl-probe` 0.2.1:
    "/etc/ssl/certs/ca-certificates.crt",
    "/etc/pki/ca-trust/extracted/pem/tls-ca-bundle.pem",
    "/etc/pki/tls/certs/ca-bundle.crt",
    "/etc/ssl/ca-bundle.pem",
    "/etc/pki/tls/cacert.pem",
    "/etc/ssl/cert.pem",
    "/opt/etc/ssl/certs/ca-certificates.crt",
    "/etc/ssl/certs/cacert.pem",
    // Complete Linux `CERTIFICATE_DIRS` from pinned `openssl-probe` 0.2.1:
    "/etc/ssl/certs",
    "/etc/pki/tls/certs",
    "/etc/security/certificates",
];

#[cfg(target_os = "linux")]
fn linux_trust_roots_signature_with_env(
    cert_file: Option<&std::ffi::OsStr>,
    cert_dir: Option<&std::ffi::OsStr>,
) -> Option<blake3::Hash> {
    let stable_before = std::time::SystemTime::now().checked_sub(TRUST_RACY_CLEAN_WINDOW)?;
    let mut paths = Vec::with_capacity(LINUX_TRUST_PATHS.len() + 2);
    if let Some(file) = cert_file.filter(|value| !value.is_empty()) {
        paths.push(std::path::PathBuf::from(file));
    }
    if let Some(dirs) = cert_dir.filter(|value| !value.is_empty()) {
        paths.extend(std::env::split_paths(dirs));
    }
    paths.extend(LINUX_TRUST_PATHS.iter().map(std::path::PathBuf::from));
    linux_trust_signature_for_paths(cert_file, cert_dir, &paths, stable_before)
}

#[cfg(target_os = "linux")]
fn hash_bytes(hasher: &mut blake3::Hasher, bytes: &[u8]) {
    hasher.update(&(bytes.len() as u64).to_le_bytes());
    hasher.update(bytes);
}

#[cfg(target_os = "linux")]
fn hash_metadata(
    hasher: &mut blake3::Hasher,
    meta: &std::fs::Metadata,
    stable_before: std::time::SystemTime,
    cutoff_since_epoch: std::time::Duration,
) -> bool {
    use std::os::unix::fs::MetadataExt as _;

    let Ok(modified) = meta.modified() else {
        return false;
    };
    if modified >= stable_before {
        return false;
    }
    let ctime_secs = meta.ctime();
    let ctime_nanos = meta.ctime_nsec();
    if ctime_secs < 0
        || ctime_nanos < 0
        || (ctime_secs as u64, ctime_nanos as u32)
            >= (
                cutoff_since_epoch.as_secs(),
                cutoff_since_epoch.subsec_nanos(),
            )
    {
        return false;
    }
    let Ok(modified_since_epoch) = modified.duration_since(std::time::UNIX_EPOCH) else {
        return false;
    };
    hasher.update(&meta.dev().to_le_bytes());
    hasher.update(&meta.ino().to_le_bytes());
    hasher.update(&meta.len().to_le_bytes());
    hasher.update(&modified_since_epoch.as_secs().to_le_bytes());
    hasher.update(&modified_since_epoch.subsec_nanos().to_le_bytes());
    hasher.update(&ctime_secs.to_le_bytes());
    hasher.update(&ctime_nanos.to_le_bytes());
    hasher.update(&meta.mode().to_le_bytes());
    true
}

#[cfg(target_os = "linux")]
fn linux_trust_signature_for_paths(
    cert_file_env: Option<&std::ffi::OsStr>,
    cert_dir_env: Option<&std::ffi::OsStr>,
    paths: &[std::path::PathBuf],
    stable_before: std::time::SystemTime,
) -> Option<blake3::Hash> {
    let cutoff_since_epoch = stable_before.duration_since(std::time::UNIX_EPOCH).ok()?;
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"kit-linux-trust-roots-v1");
    hash_bytes(
        &mut hasher,
        cert_file_env.map_or(&[], |value| value.as_encoded_bytes()),
    );
    hash_bytes(
        &mut hasher,
        cert_dir_env.map_or(&[], |value| value.as_encoded_bytes()),
    );

    for path in paths {
        hash_bytes(&mut hasher, path.as_os_str().as_encoded_bytes());
        if let Ok(sym) = std::fs::symlink_metadata(path)
            && sym.file_type().is_symlink()
        {
            hasher.update(&[2]);
            let target = std::fs::read_link(path).ok()?;
            hash_bytes(&mut hasher, target.as_os_str().as_encoded_bytes());
            if !hash_metadata(&mut hasher, &sym, stable_before, cutoff_since_epoch) {
                return None;
            }
        }
        match std::fs::metadata(path) {
            Ok(meta) => {
                hasher.update(&[1]);
                if !hash_metadata(&mut hasher, &meta, stable_before, cutoff_since_epoch) {
                    return None;
                }
                if meta.is_dir() {
                    let mut entries: Vec<_> = std::fs::read_dir(path)
                        .ok()?
                        .collect::<Result<Vec<_>, _>>()
                        .ok()?;
                    entries.sort_by_key(|entry| entry.file_name());
                    for entry in entries {
                        let name = entry.file_name();
                        hash_bytes(&mut hasher, name.as_encoded_bytes());
                        let entry_path = entry.path();
                        if let Ok(sym) = std::fs::symlink_metadata(&entry_path)
                            && sym.file_type().is_symlink()
                        {
                            hasher.update(&[2]);
                            let target = std::fs::read_link(&entry_path).ok()?;
                            hash_bytes(&mut hasher, target.as_os_str().as_encoded_bytes());
                            if !hash_metadata(&mut hasher, &sym, stable_before, cutoff_since_epoch)
                            {
                                return None;
                            }
                        }
                        match std::fs::metadata(&entry_path) {
                            Ok(entry_meta) => {
                                hasher.update(&[1]);
                                if !hash_metadata(
                                    &mut hasher,
                                    &entry_meta,
                                    stable_before,
                                    cutoff_since_epoch,
                                ) {
                                    return None;
                                }
                            }
                            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                                hasher.update(&[0]);
                            }
                            Err(_) => return None,
                        }
                    }
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                hasher.update(&[0]);
            }
            Err(_) => return None,
        }
    }
    Some(hasher.finalize())
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::SharedHttpClient;

    #[test]
    fn scopes_cached_clients_to_their_owning_tokio_runtime() {
        let cache = SharedHttpClient::new();
        let builds = AtomicUsize::new(0);
        let build = || -> Result<reqwest::Client, &'static str> {
            builds.fetch_add(1, Ordering::SeqCst);
            reqwest::Client::builder().build().map_err(|_| "build")
        };

        // Outside a Tokio runtime, never caches.
        cache.get_or_try_init(build).unwrap();
        cache.get_or_try_init(build).unwrap();
        assert_eq!(builds.load(Ordering::SeqCst), 2);

        // Within one Tokio runtime, reuses the cached client.
        let rt1 = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt1.block_on(async {
            cache.get_or_try_init(build).unwrap();
            cache.get_or_try_init(build).unwrap();
        });
        assert_eq!(builds.load(Ordering::SeqCst), 3);
        drop(rt1);

        // A later Tokio runtime gets a fresh client and drops the old pool.
        let rt2 = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt2.block_on(async {
            cache.get_or_try_init(build).unwrap();
            cache.get_or_try_init(build).unwrap();
        });
        assert_eq!(builds.load(Ordering::SeqCst), 4);
    }

    #[test]
    fn async_cache_reuses_client_within_runtime_and_rebuilds_across_runtimes() {
        static CACHE: SharedHttpClient = SharedHttpClient::new();
        static BUILDS: AtomicUsize = AtomicUsize::new(0);
        fn build() -> Result<reqwest::Client, &'static str> {
            BUILDS.fetch_add(1, Ordering::SeqCst);
            reqwest::Client::builder().build().map_err(|_| "build")
        }

        let rt1 = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt1.block_on(async {
            CACHE.get_or_try_init_async(build).await.unwrap();
            CACHE.get_or_try_init_async(build).await.unwrap();
        });
        assert_eq!(BUILDS.load(Ordering::SeqCst), 1);
        drop(rt1);

        let rt2 = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt2.block_on(async {
            CACHE.get_or_try_init_async(build).await.unwrap();
            CACHE.get_or_try_init_async(build).await.unwrap();
        });
        assert_eq!(BUILDS.load(Ordering::SeqCst), 2);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn linux_trust_signature_detects_bundle_replacement_and_racy_writes() {
        let dir = tempfile::tempdir().unwrap();
        let bundle = dir.path().join("ca-certificates.crt");
        std::fs::write(&bundle, b"root-a").unwrap();
        let modified = std::fs::metadata(&bundle).unwrap().modified().unwrap();

        // At or before the file's own mtime, treat as racily clean.
        assert!(
            super::linux_trust_signature_for_paths(
                Some(bundle.as_os_str()),
                None,
                std::slice::from_ref(&bundle),
                modified,
            )
            .is_none()
        );

        let future = modified + std::time::Duration::from_secs(60);
        let sig1 = super::linux_trust_signature_for_paths(
            Some(bundle.as_os_str()),
            None,
            std::slice::from_ref(&bundle),
            future,
        )
        .unwrap();

        std::fs::write(&bundle, b"root-b-updated").unwrap();
        let future2 = std::fs::metadata(&bundle).unwrap().modified().unwrap()
            + std::time::Duration::from_secs(60);
        let sig2 = super::linux_trust_signature_for_paths(
            Some(bundle.as_os_str()),
            None,
            std::slice::from_ref(&bundle),
            future2,
        )
        .unwrap();
        assert_ne!(sig1, sig2);

        // In-place PEM edit inside a trust directory changes the signature even
        // when the directory's own mtime/ctime is unchanged.
        let trust_dir = tempfile::tempdir().unwrap();
        let pem = trust_dir.path().join("corp-ca.pem");
        std::fs::write(&pem, b"-----BEGIN CERTIFICATE-----\nAAA\n").unwrap();
        let dir_future = std::fs::metadata(&pem).unwrap().modified().unwrap()
            + std::time::Duration::from_secs(60);
        let dir_sig1 = super::linux_trust_signature_for_paths(
            None,
            Some(trust_dir.path().as_os_str()),
            &[trust_dir.path().to_path_buf()],
            dir_future,
        )
        .unwrap();
        std::fs::write(&pem, b"-----BEGIN CERTIFICATE-----\nBBB-ROTATED\n").unwrap();
        let dir_future2 = std::fs::metadata(&pem).unwrap().modified().unwrap()
            + std::time::Duration::from_secs(60);
        let dir_sig2 = super::linux_trust_signature_for_paths(
            None,
            Some(trust_dir.path().as_os_str()),
            &[trust_dir.path().to_path_buf()],
            dir_future2,
        )
        .unwrap();
        assert_ne!(dir_sig1, dir_sig2);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn linux_trust_paths_cover_all_openssl_probe_candidates() {
        for required in [
            "/etc/ssl/certs/ca-certificates.crt",
            "/etc/pki/ca-trust/extracted/pem/tls-ca-bundle.pem",
            "/etc/pki/tls/certs/ca-bundle.crt",
            "/etc/ssl/ca-bundle.pem",
            "/etc/pki/tls/cacert.pem",
            "/etc/ssl/cert.pem",
            "/opt/etc/ssl/certs/ca-certificates.crt",
            "/etc/ssl/certs/cacert.pem",
            "/etc/ssl/certs",
            "/etc/pki/tls/certs",
            "/etc/security/certificates",
        ] {
            assert!(
                super::LINUX_TRUST_PATHS.contains(&required),
                "missing Linux trust candidate {required}"
            );
        }
    }
}
