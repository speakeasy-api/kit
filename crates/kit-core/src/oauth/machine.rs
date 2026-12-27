//! Short-lived machine credentials. Only interactive grants enter durable storage.
use std::{
    collections::{HashMap, VecDeque},
    path::Path,
    sync::Arc,
    time::Duration,
};

use tokio::sync::{Mutex, OwnedMutexGuard};
use tracing::instrument::WithSubscriber;
use zeroize::Zeroizing;

pub(crate) const ACQUISITION_TIMEOUT: Duration = Duration::from_secs(60);

/// SDKs may log arbitrary fields from the token response. Silence just the
/// exchange future so reflected credentials and assertions cannot enter logs.
pub(crate) async fn exchange<T>(request: impl Future<Output = T>) -> T {
    request
        .with_subscriber(tracing::subscriber::NoSubscriber::default())
        .await
}

pub(crate) fn refresh_at(expires_at: Option<u64>, skew_secs: u64) -> u64 {
    expires_at.map_or(u64::MAX, |expiry| expiry.saturating_sub(skew_secs))
}

pub(crate) fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .unwrap_or(u64::MAX)
}

pub(crate) async fn read_secret(path: &Path) -> Result<Zeroizing<Vec<u8>>, String> {
    use tokio::io::AsyncReadExt;
    // Provisioning may rotate symlinks; check both the path and opened handle.
    // Nonblocking open also rejects a FIFO substituted between those checks.
    if !tokio::fs::metadata(path)
        .await
        .map_err(|_| "could not inspect machine OAuth credential file")?
        .is_file()
    {
        return Err("machine OAuth credential must be a regular file".into());
    }
    let mut options = tokio::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    options.custom_flags(libc::O_NONBLOCK);
    let file = options
        .open(path)
        .await
        .map_err(|_| "could not open machine OAuth credential file")?;
    if !file
        .metadata()
        .await
        .map_err(|_| "could not inspect machine OAuth credential file")?
        .is_file()
    {
        return Err("machine OAuth credential must be a regular file".into());
    }
    let mut bytes = Zeroizing::new(Vec::new());
    file.take(65537)
        .read_to_end(&mut bytes)
        .await
        .map_err(|_| "could not read machine OAuth credential file")?;
    if bytes.is_empty() || bytes.len() > 65536 {
        return Err("machine OAuth credential must contain 1–65536 bytes".into());
    }
    Ok(bytes)
}

pub(crate) async fn read_client_secret(path: &Path) -> Result<Zeroizing<String>, String> {
    let bytes = read_secret(path).await?;
    let secret = std::str::from_utf8(&bytes)
        .map_err(|_| "machine OAuth secret must be UTF-8")?
        .trim_end_matches(['\r', '\n']);
    if secret.is_empty() {
        return Err("machine OAuth secret must not be empty".into());
    }
    Ok(Zeroizing::new(secret.to_owned()))
}

pub(crate) fn is_env_var_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .enumerate()
            .all(|(i, b)| b == b'_' || b.is_ascii_alphabetic() || (i > 0 && b.is_ascii_digit()))
}

/// Resolve on every acquisition so credential rotations don't require a restart.
pub(crate) async fn resolve_secret_ref(reference: &str) -> Result<Zeroizing<String>, String> {
    if let Some(path) = reference.strip_prefix("file:") {
        let path = Path::new(path);
        if !path.is_absolute() {
            return Err("file: secret reference must use an absolute path".into());
        }
        return read_client_secret(path).await;
    }
    let name = reference.strip_prefix("env:").unwrap_or(reference);
    if !is_env_var_name(name) {
        return Err("invalid secret reference; use `env:VAR_NAME`, `file:/absolute/path`, or an environment variable name".into());
    }
    let mut value = Zeroizing::new(
        std::env::var(name).map_err(|_| format!("environment variable `{name}` is not set"))?,
    );
    let len = value.trim_end_matches(['\r', '\n']).len();
    if len == 0 {
        return Err(format!("environment variable `{name}` is empty"));
    }
    value.truncate(len);
    Ok(value)
}

/// For adapters that don't already own a transport session gate. Only the
/// binding's lock spans discovery and exchange, never the registry lock.
#[derive(Default)]
pub(crate) struct Sessions(Mutex<SessionsRegistry>);

const SESSION_PRUNE_MIN: usize = 64;
const SESSION_PRUNE_INTERVAL_SECS: u64 = 60;
const PREFERRED_METHOD_CAPACITY: usize = 256;

struct SessionsRegistry {
    slots: HashMap<String, Arc<Mutex<Session>>>,
    next_prune_len: usize,
    last_prune_at: u64,
    /// Retains learned auth methods for pruned bindings under a bounded cap so
    /// expiring a token does not force a rejected Basic fallback on reconnect.
    preferred_methods: HashMap<String, &'static str>,
    preferred_order: VecDeque<String>,
}

impl Default for SessionsRegistry {
    fn default() -> Self {
        Self {
            slots: HashMap::new(),
            next_prune_len: SESSION_PRUNE_MIN,
            last_prune_at: 0,
            preferred_methods: HashMap::new(),
            preferred_order: VecDeque::new(),
        }
    }
}

impl SessionsRegistry {
    fn remember_method(&mut self, key: String, method: &'static str) {
        if let Some(existing) = self.preferred_methods.get_mut(&key) {
            *existing = method;
            return;
        }
        while self.preferred_methods.len() >= PREFERRED_METHOD_CAPACITY {
            let Some(oldest) = self.preferred_order.pop_front() else {
                break;
            };
            self.preferred_methods.remove(&oldest);
        }
        self.preferred_order.push_back(key.clone());
        self.preferred_methods.insert(key, method);
    }
}

impl Sessions {
    pub(crate) async fn lock(&self, key: &str) -> OwnedMutexGuard<Session> {
        let (slot, pruned) = {
            let mut registry = self.0.lock().await;
            let mut pruned = Vec::new();
            // Sweep on burst growth or periodically once the registry is at
            // least `SESSION_PRUNE_MIN` so idle expired bindings are still
            // reclaimed when the total binding count stabilizes.
            let current_time = now();
            let should_prune = registry.slots.len() >= registry.next_prune_len
                || (registry.slots.len() >= SESSION_PRUNE_MIN
                    && current_time.saturating_sub(registry.last_prune_at)
                        >= SESSION_PRUNE_INTERVAL_SECS);
            if should_prune {
                let mut remembered = Vec::new();
                registry.slots.retain(|existing_key, slot| {
                    let Some(guard) = (existing_key != key && Arc::strong_count(slot) == 1)
                        .then(|| slot.try_lock().ok())
                        .flatten()
                    else {
                        return true;
                    };
                    if !guard.is_expired_at(current_time) {
                        return true;
                    }
                    if let Some(method) = guard.preferred_method {
                        remembered.push((existing_key.clone(), method));
                    }
                    drop(guard);
                    pruned.push(Arc::clone(slot));
                    false
                });
                for (existing_key, method) in remembered {
                    registry.remember_method(existing_key, method);
                }
                registry.last_prune_at = current_time;
                registry.next_prune_len = registry
                    .slots
                    .len()
                    .saturating_mul(2)
                    .max(SESSION_PRUNE_MIN);
            }
            let remembered_method = registry.preferred_methods.get(key).copied();
            let slot = registry
                .slots
                .entry(key.to_owned())
                .or_insert_with(|| {
                    Arc::new(Mutex::new(Session {
                        cached: None,
                        preferred_method: remembered_method,
                    }))
                })
                .clone();
            (slot, pruned)
        };
        drop(pruned);
        slot.lock_owned().await
    }
}

#[derive(Default)]
pub(crate) struct Session {
    cached: Option<Acquisition>,
    pub(crate) preferred_method: Option<&'static str>,
}

pub(crate) struct Acquisition {
    pub(crate) token: Zeroizing<String>,
    pub(crate) generation: String,
    refresh_at: u64,
}

impl Session {
    fn is_expired_at(&self, current_time: u64) -> bool {
        self.cached
            .as_ref()
            .is_none_or(|current| current_time >= current.refresh_at)
    }

    /// Retire a rejected acquisition before any fallible work. Cancellation
    /// leaves the slot empty; a late challenge cannot retire a newer token.
    pub(crate) fn reusable(&mut self, rejected: Option<&str>) -> Option<&Acquisition> {
        if let Some(current) = &self.cached
            && (now() >= current.refresh_at || rejected == Some(current.generation.as_str()))
        {
            self.cached = None;
        }
        self.cached.as_ref()
    }

    pub(crate) fn publish(
        &mut self,
        token: String,
        expires_at: Option<u64>,
        method: &'static str,
    ) -> Result<&Acquisition, String> {
        // The replay immediately following a challenge must be able to use the
        // new token even if its full lifetime is shorter than the usual skew.
        let skew = expires_at.map_or(0, |expiry| (expiry.saturating_sub(now()) / 10).min(60));
        let acquisition = Acquisition {
            token: Zeroizing::new(token),
            generation: super::new_generation()?,
            refresh_at: refresh_at(expires_at, skew),
        };
        self.preferred_method = Some(method);
        Ok(self.cached.insert(acquisition))
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn rejection_survives_cancelled_acquisition_and_late_challenges() {
        let sessions = Sessions::default();
        let mut slot = sessions.lock("service").await;
        let first = slot
            .publish("first".into(), None, "basic")
            .unwrap()
            .generation
            .clone();
        drop(slot);

        let mut cancelled = Box::pin(async {
            let mut slot = sessions.lock("service").await;
            assert!(slot.reusable(Some(&first)).is_none());
            std::future::pending::<()>().await;
        });
        assert!(futures_util::poll!(&mut cancelled).is_pending());
        let mut waiter = Box::pin(sessions.lock("service"));
        assert!(futures_util::poll!(&mut waiter).is_pending());
        drop(cancelled);
        let mut slot = waiter.await;
        assert!(slot.reusable(None).is_none());
        slot.publish("second".into(), None, "basic").unwrap();
        assert_eq!(
            slot.reusable(Some(&first)).unwrap().token.as_str(),
            "second"
        );
    }

    #[test]
    fn expired_tokens_are_not_reused() {
        let mut slot = Session::default();
        slot.publish("short".into(), Some(now()), "basic").unwrap();
        assert!(slot.reusable(None).is_none());
        assert_eq!(refresh_at(Some(5), 30), 0);
        assert_eq!(refresh_at(None, 30), u64::MAX);
    }

    #[tokio::test]
    async fn prunes_expired_unreferenced_slots_while_preserving_live_held_and_preferred_methods() {
        let sessions = Sessions::default();
        // Fill past threshold with expired unreferenced slots, including one
        // with a learned non-default auth method.
        for i in 0..SESSION_PRUNE_MIN {
            let mut slot = sessions.lock(&format!("expired-{i}")).await;
            let method = if i == 0 {
                "client_secret_post"
            } else {
                "basic"
            };
            slot.publish("old".into(), Some(now()), method).unwrap();
        }
        // Keep one unexpired cached token and one actively held slot.
        {
            let mut live = sessions.lock("live-token").await;
            live.publish("fresh".into(), None, "post").unwrap();
        }
        let held = sessions.lock("held-slot").await;

        let _trigger = sessions.lock("trigger").await;
        {
            let registry = sessions.0.lock().await;
            assert!(
                registry.slots.len() <= 3,
                "expired unreferenced slots should be pruned (remaining: {})",
                registry.slots.len()
            );
            assert!(registry.slots.contains_key("live-token"));
            assert!(registry.slots.contains_key("held-slot"));
            assert!(registry.slots.contains_key("trigger"));
        }
        // Reconnecting to a pruned binding restores its learned preferred_method.
        let reconnected = sessions.lock("expired-0").await;
        assert_eq!(reconnected.preferred_method, Some("client_secret_post"));
        drop(reconnected);
        drop(held);
    }

    #[tokio::test]
    async fn periodic_sweep_reclaims_expired_slots_at_stable_binding_count() {
        let sessions = Sessions::default();
        let mut held = Vec::new();
        for i in 0..SESSION_PRUNE_MIN {
            let mut slot = sessions.lock(&format!("held-{i}")).await;
            slot.publish("old".into(), Some(now()), "basic").unwrap();
            held.push(slot);
        }
        // First sweep sees all 64 slots held and raises next_prune_len to 128.
        drop(sessions.lock("active").await);
        assert!(sessions.0.lock().await.next_prune_len > SESSION_PRUNE_MIN);

        // Release all held slots and advance past the periodic sweep interval.
        drop(held);
        sessions.0.lock().await.last_prune_at =
            now().saturating_sub(SESSION_PRUNE_INTERVAL_SECS + 1);
        drop(sessions.lock("active").await);

        let registry = sessions.0.lock().await;
        assert_eq!(registry.slots.len(), 1);
        assert!(registry.slots.contains_key("active"));
    }
}
