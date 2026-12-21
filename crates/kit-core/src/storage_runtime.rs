//! Process-lifetime recovery and shutdown coordination for internal storage.

use std::{
    io::Write as _,
    sync::{Condvar, Mutex, OnceLock},
    time::Duration,
};

use tokio_util::sync::CancellationToken;

static SHUTDOWN: OnceLock<CancellationToken> = OnceLock::new();
static WORKER: OnceLock<()> = OnceLock::new();
static WAKEUP: OnceLock<(Mutex<u64>, Condvar)> = OnceLock::new();

fn wakeup() -> &'static (Mutex<u64>, Condvar) {
    WAKEUP.get_or_init(|| (Mutex::new(0), Condvar::new()))
}

pub(crate) fn notify_recovery_worker() {
    let (lock, cvar) = wakeup();
    if let Ok(mut generation) = lock.lock() {
        *generation = generation.wrapping_add(1);
        cvar.notify_all();
    }
}

fn wakeup_generation() -> u64 {
    let (lock, _) = wakeup();
    lock.lock().map_or(0, |generation| *generation)
}

fn wait_for_wakeup(seen: u64, timeout: Option<Duration>) {
    let (lock, cvar) = wakeup();
    let Ok(mut generation) = lock.lock() else {
        if let Some(duration) = timeout {
            std::thread::sleep(duration);
        }
        return;
    };
    if *generation != seen {
        return;
    }
    match timeout {
        Some(duration) => {
            let _ = cvar.wait_timeout_while(generation, duration, |current| *current == seen);
        }
        None => {
            while *generation == seen {
                match cvar.wait(generation) {
                    Ok(guard) => generation = guard,
                    Err(_) => return,
                }
            }
        }
    }
}

pub fn shutdown_token() -> &'static CancellationToken {
    SHUTDOWN.get_or_init(CancellationToken::new)
}

pub fn request_shutdown() {
    shutdown_token().cancel();
    notify_recovery_worker();
}

static ALLOCATION_FAILURE_CLEANUP: std::sync::OnceLock<fn()> = std::sync::OnceLock::new();

/// Registers a one-shot best-effort cleanup hook run before aborting on
/// allocation failure (for example, restoring terminal modes).
#[doc(hidden)]
pub fn register_allocation_failure_cleanup(cleanup: fn()) {
    let _ = ALLOCATION_FAILURE_CLEANUP.set(cleanup);
}

/// Actual allocator failure cannot safely reach callers that format errors.
///
/// Use only static writes and best-effort terminal cleanup, then skip destructors
/// and runtime teardown. This is not the configurable overlay-budget exit path.
fn noallocation_failure_exit() -> ! {
    if let Some(cleanup) = ALLOCATION_FAILURE_CLEANUP.get() {
        cleanup();
    }
    let _ = std::io::stderr().write_all(
        b"kit: memory allocation failed; exiting immediately. Unpersisted internal storage changes will be lost.\n",
    );
    std::process::exit(1);
}

/// Stop background work and make one final bounded-queue recovery pass.
///
/// Call synchronously after command work ends, before returning from main. This
/// does not wait for storage capacity to return or retry indefinitely. Passing
/// the service explicitly also permits isolated fault-injection tests.
pub fn finish_recovery(filesystem: &crate::resilient_fs::Fs) -> std::io::Result<()> {
    request_shutdown();
    let _ = filesystem.recover();
    let status = filesystem.status();
    if status.pending_operations > 0 {
        let _ = std::io::stderr().write_all(
            b"kit: exiting with unpersisted internal storage changes; pending in-memory data will be lost at process exit.\n",
        );
        return Err(std::io::Error::new(
            std::io::ErrorKind::WriteZero,
            "pending internal storage changes could not be persisted before exit",
        ));
    }
    if status.exhausted {
        let _ = std::io::stderr().write_all(
            b"kit: internal storage memory budget was exhausted; not all requested changes were accepted.\n",
        );
        return Err(std::io::Error::other(
            "internal storage budget exhausted before exit",
        ));
    }
    Ok(())
}

/// Retry the optional storage domain without turning loss into process failure.
/// The service, not this worker, owns buffering, ordering, and replay. No worker
/// state is shared: only Fs's existing synchronization coordinates concurrent
/// submission, recovery, and the final pass. Abandonment releases queued images
/// and leases outside the filesystem guard; poison is never recovered.
fn recover_best_effort(
    filesystem: &crate::resilient_fs::Fs,
) -> Option<crate::resilient_fs::BestEffortStatus> {
    use crate::resilient_fs::BestEffortStatus;
    match filesystem.best_effort_status()? {
        BestEffortStatus::Ready | BestEffortStatus::Buffered => {
            let _ = filesystem.recover();
        }
        BestEffortStatus::Dropped | BestEffortStatus::Poisoned => {}
    }
    if filesystem.best_effort_status() == Some(BestEffortStatus::Dropped) {
        let _ = filesystem.abandon_best_effort();
    }
    filesystem.best_effort_status()
}

fn report_best_effort(
    status: Option<crate::resilient_fs::BestEffortStatus>,
    previous: &mut Option<crate::resilient_fs::BestEffortStatus>,
) {
    use crate::resilient_fs::BestEffortStatus;
    if status == *previous {
        return;
    }
    let message: Option<&[u8]> = match status {
        Some(BestEffortStatus::Buffered) => Some(
            b"kit: transcript storage is buffered in memory; history may be lost if Kit exits before storage recovers.\n",
        ),
        Some(BestEffortStatus::Dropped | BestEffortStatus::Poisoned) => Some(
            b"kit: transcript persistence is disabled for this process; the agent will continue, but new history will not be saved.\n",
        ),
        Some(BestEffortStatus::Ready) if *previous == Some(BestEffortStatus::Buffered) => Some(
            b"kit: transcript storage recovered; pending writes have been replayed.\n",
        ),
        _ => None,
    };
    if let Some(message) = message {
        let _ = std::io::stderr().write_all(message);
    }
    *previous = status;
}

/// Make a final bounded attempt for optional transcripts. Unpersisted history
/// is permitted to be lost and must not replace the command's exit result.
pub fn finish_best_effort_recovery(filesystem: &crate::resilient_fs::Fs) {
    let status = recover_best_effort(filesystem);
    report_best_effort(status, &mut None);
}

/// Bounded fallback interval while completely idle so transitions that cannot
/// signal the worker (such as mutex poisoning or direct non-Tokio cancellation
/// of `shutdown_token()`) are still observed.
const IDLE_RECOVERY_FALLBACK: Duration = Duration::from_secs(10);

fn next_recovery_wait(
    strict_pending: bool,
    best_pending: bool,
    pending_rebase: bool,
    exhausted: bool,
    delay_secs: u64,
) -> Duration {
    if strict_pending || best_pending || pending_rebase || exhausted {
        Duration::from_secs(delay_secs)
    } else {
        IDLE_RECOVERY_FALLBACK
    }
}

/// Start one recovery worker for the process, independent of session handles.
/// A turn completing or a session closing does not stop this worker or discard
/// the filesystem's pending changes.
pub fn start_recovery_worker() {
    // Register before starting any worker or initializing its filesystem. An
    // existing application-provided handler takes precedence.
    let _ = crate::resilient_fs::set_allocation_failure_handler(noallocation_failure_exit);
    // Bridge direct `shutdown_token().cancel()` calls when a Tokio runtime is active.
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        static SHUTDOWN_BRIDGE: OnceLock<()> = OnceLock::new();
        SHUTDOWN_BRIDGE.get_or_init(|| {
            handle.spawn(async {
                shutdown_token().cancelled().await;
                notify_recovery_worker();
            });
        });
    }
    WORKER.get_or_init(|| {
        let worker = std::thread::Builder::new()
            .name("kit-storage-recovery".into())
            .spawn(|| {
                let fs = crate::resilient_fs::global();
                let best_effort = crate::resilient_fs::best_effort_global();
                let mut best_effort_status = None;
                let mut delay = 1;
                let mut warned = false;
                loop {
                    let seen = wakeup_generation();
                    let best_status = recover_best_effort(best_effort);
                    report_best_effort(best_status, &mut best_effort_status);
                    let best_pending = best_status == Some(crate::resilient_fs::BestEffortStatus::Buffered);
                    let status = fs.status();
                    publish_status(status.pending_operations > 0 || best_pending, status.exhausted);
                    if status.exhausted {
                        let _ = std::io::stderr().write_all(
                            b"kit: internal storage memory budget exhausted; cancelling work and shutting down. Unpersisted data cannot survive process exit.\n",
                        );
                        // Shutdown drops client connections; let observers
                        // deliver the exhaustion they were just woken for.
                        if !shutdown_token().is_cancelled() && state().receiver_count() > 0 {
                            std::thread::sleep(EXHAUSTION_NOTICE_GRACE);
                        }
                        request_shutdown();
                    }
                    let mut strict_pending = status.pending_operations > 0;
                    if strict_pending {
                        if !warned {
                            let _ = std::io::stderr().write_all(
                                b"kit: internal storage is temporarily retained in memory; persistence will resume when disk storage recovers.\n",
                            );
                            warned = true;
                        }
                        let _ = fs.recover();
                        let recovered = fs.status();
                        strict_pending = recovered.pending_operations > 0;
                        publish_status(strict_pending || best_pending, recovered.exhausted);
                        if !strict_pending {
                            let _ = std::io::stderr().write_all(
                                b"kit: internal storage recovered; pending changes are persisted.\n",
                            );
                            warned = false;
                            delay = 1;
                        } else {
                            delay = (delay * 2).min(30);
                        }
                    } else {
                        if fs.has_pending_rebase() {
                            let _ = fs.recover();
                        }
                        if warned {
                            let _ = std::io::stderr().write_all(
                                b"kit: internal storage recovered; pending changes are persisted.\n",
                            );
                            warned = false;
                        }
                        delay = 1;
                    }
                    if shutdown_token().is_cancelled() {
                        // One final best-effort pass; never discard pending data
                        // merely because a caller or observer was dropped.
                        let _ = fs.recover();
                        finish_best_effort_recovery(best_effort);
                        return;
                    }
                    let pending_rebase = fs.has_pending_rebase() || best_effort.has_pending_rebase();
                    let timeout = next_recovery_wait(
                        strict_pending,
                        best_pending,
                        pending_rebase,
                        status.exhausted,
                        delay,
                    );
                    wait_for_wakeup(seen, Some(timeout));
                }
            });
        if worker.is_err() {
            let _ = std::io::stderr().write_all(
                b"kit: could not start internal storage recovery; shutting down.\n",
            );
            request_shutdown();
        }
    });
}

const EXHAUSTION_NOTICE_GRACE: Duration = Duration::from_millis(250);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct StorageState {
    pub(crate) pending: bool,
    pub(crate) exhausted: bool,
}

fn state() -> &'static tokio::sync::watch::Sender<StorageState> {
    static STATE: OnceLock<tokio::sync::watch::Sender<StorageState>> = OnceLock::new();
    STATE.get_or_init(|| tokio::sync::watch::channel(StorageState::default()).0)
}

/// Latest process-wide durability state. Observers see the newest value, not
/// every intermediate transition.
pub(crate) fn subscribe() -> tokio::sync::watch::Receiver<StorageState> {
    state().subscribe()
}

fn publish_status(pending: bool, exhausted: bool) {
    let next = StorageState { pending, exhausted };
    state().send_if_modified(|current| {
        let changed = *current != next;
        *current = next;
        changed
    });
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
mod tests {
    #[test]
    fn optional_storage_loss_does_not_exhaust_strict_storage_or_fail_final_pass() {
        use crate::resilient_fs::{BestEffortStatus, DiskBackend, Fs};
        let directory = tempfile::tempdir().unwrap();
        let strict = Fs::new(std::sync::Arc::new(DiskBackend));
        let optional = strict.best_effort(0, 0);
        // A successful immediate disk write needs no buffer budget. Exercise
        // explicit loss through the production abandonment boundary instead.
        optional
            .write(directory.path().join("transcript"), b"prefix")
            .unwrap();
        optional.abandon_best_effort().unwrap();
        assert!(
            optional
                .write(directory.path().join("transcript"), b"lost tail")
                .is_err()
        );
        assert_eq!(
            optional.best_effort_status(),
            Some(BestEffortStatus::Dropped)
        );
        super::finish_best_effort_recovery(&optional);
        assert_eq!(optional.status().pending_operations, 0);
        assert_eq!(optional.status().retained_bytes, 0);
        assert!(!strict.status().exhausted);
        strict
            .write(directory.path().join("strict"), b"important")
            .unwrap();
        strict
            .require_disk(directory.path().join("strict"))
            .unwrap();
        assert_eq!(
            strict.read(directory.path().join("strict")).unwrap(),
            b"important"
        );
    }

    #[test]
    fn idle_recovery_pass_preserves_prepared_session_rename() {
        use crate::resilient_fs::{BestEffortStatus, DiskBackend, Fs};
        let root = tempfile::tempdir().unwrap();
        let directory = root.path().join(".kit/sessions");
        std::fs::create_dir_all(&directory).unwrap();
        let id = crate::session::new_id();
        let transcript = serde_json::json!({
            "schema_version": 1,
            "session_id": id,
            "generation": 1,
            "item": agentkit_core::Item::text(agentkit_core::ItemKind::User, "Original title"),
        })
        .to_string();
        std::fs::write(directory.join(format!("{id}.jsonl")), &transcript).unwrap();
        // Match the worker's distinct strict and best-effort services without
        // touching process-global queues or relying on a timer/thread race.
        let strict = Fs::new(std::sync::Arc::new(DiskBackend));
        let optional = strict.best_effort(1024 * 1024, 1024);
        let storage = tempfile::tempdir().unwrap();
        let prepared = crate::session::prepare_display_name_in(
            &optional,
            root.path(),
            storage.path(),
            &id,
            Some("Renamed"),
        )
        .unwrap();
        assert_eq!(
            super::recover_best_effort(&optional),
            Some(BestEffortStatus::Ready)
        );
        assert_eq!(strict.status().pending_operations, 0);
        assert_eq!(prepared.commit().unwrap().as_deref(), Some("Renamed"));
        let metadata_directory = std::fs::read_dir(storage.path())
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        assert_eq!(
            std::fs::read_to_string(metadata_directory.join(format!("{id}.metadata.json")))
                .unwrap(),
            "{\"display_name\":\"Renamed\"}\n"
        );
        assert_eq!(
            std::fs::read_to_string(directory.join(format!("{id}.jsonl"))).unwrap(),
            transcript
        );
    }

    #[test]
    fn optional_recovery_does_not_operate_on_a_strict_service() {
        let strict =
            crate::resilient_fs::Fs::new(std::sync::Arc::new(crate::resilient_fs::DiskBackend));
        assert_eq!(super::recover_best_effort(&strict), None);
        let mut previous = None;
        super::report_best_effort(None, &mut previous);
        assert_eq!(previous, None);
    }

    #[test]
    fn allocation_failure_exit_is_nonzero_without_protocol_stdout() {
        const CHILD: &str = "KIT_ALLOCATION_EXIT_TEST_CHILD";
        if std::env::var_os(CHILD).is_some() {
            super::noallocation_failure_exit();
        }
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "storage_runtime::tests::allocation_failure_exit_is_nonzero_without_protocol_stdout",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(1));
        assert_eq!(
            output.stderr,
            b"kit: memory allocation failed; exiting immediately. Unpersisted internal storage changes will be lost.\n"
        );
        // The test harness writes its own banner, but no terminal escapes may
        // contaminate a process that never entered the TUI.
        assert!(!output.stdout.contains(&0x1b));
    }

    #[test]
    fn wait_for_wakeup_unblocks_before_and_during_wait() {
        let seen = super::wakeup_generation();
        super::notify_recovery_worker();
        // Notification recorded before waiting returns immediately without blocking.
        super::wait_for_wakeup(seen, None);

        let before = super::wakeup_generation();
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let waiter = std::thread::spawn(move || {
            let _ = entered_tx.send(());
            super::wait_for_wakeup(before, None);
        });
        entered_rx.recv().unwrap();
        super::notify_recovery_worker();
        waiter.join().unwrap();
    }

    #[test]
    fn drained_dropped_best_effort_scope_does_not_self_wake_recovery_worker() {
        const CHILD: &str = "KIT_DRAINED_TOMBSTONE_WAKEUP_TEST_CHILD";
        if std::env::var_os(CHILD).is_none() {
            // Isolate from parallel tests that legitimately advance the process-wide
            // recovery wakeup counter.
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "storage_runtime::tests::drained_dropped_best_effort_scope_does_not_self_wake_recovery_worker",
                    "--nocapture",
                ])
                .env(CHILD, "1")
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "child test failed: stdout={} stderr={}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }
        use crate::resilient_fs::{BestEffortStatus, DiskBackend, Fs};
        let directory = tempfile::tempdir().unwrap();
        let strict = Fs::new(std::sync::Arc::new(DiskBackend));
        let optional = strict.best_effort(1024, 16);
        optional
            .write(directory.path().join("transcript"), b"prefix")
            .unwrap();
        optional.abandon_best_effort().unwrap();
        assert_eq!(
            optional.best_effort_status(),
            Some(BestEffortStatus::Dropped)
        );
        // Once drained, repeated recovery passes over the dropped tombstone must
        // not advance the wakeup generation into a tight self-wakeup loop.
        let seen = super::wakeup_generation();
        assert_eq!(
            super::recover_best_effort(&optional),
            Some(BestEffortStatus::Dropped)
        );
        assert_eq!(super::wakeup_generation(), seen);
    }

    #[test]
    fn recovery_wait_uses_backoff_for_pending_rebase_and_bounded_fallback_when_idle() {
        use std::time::Duration;
        assert_eq!(
            super::next_recovery_wait(false, false, true, false, 1),
            Duration::from_secs(1)
        );
        assert_eq!(
            super::next_recovery_wait(false, false, false, false, 1),
            super::IDLE_RECOVERY_FALLBACK
        );
    }
}
