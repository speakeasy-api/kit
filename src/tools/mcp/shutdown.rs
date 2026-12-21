use tokio::task::JoinHandle;
use tokio_util::{
    sync::{CancellationToken, DropGuard},
    task::TaskTracker,
};

use super::McpRuntime;

/// Initializers survive their waiters, but not the isolated session that owns
/// their manager. Each new manager gets a fresh tracker and cancellation token.
#[derive(Clone, Default)]
pub(crate) struct Initializers {
    stop: CancellationToken,
    tasks: TaskTracker,
}

impl McpRuntime {
    pub(crate) fn session_initializers(&self) -> Initializers {
        self.inner.initializers.clone()
    }
}

impl Initializers {
    pub(super) fn spawn<T: Send + 'static>(
        &self,
        work: impl Future<Output = Result<T, String>> + Send + 'static,
    ) -> JoinHandle<Result<T, String>> {
        let stop = self.stop.clone();
        self.tasks.spawn(async move {
            // Registration precedes polling. Even a late admission racing close
            // observes cancellation before it can start a transport.
            stop.run_until_cancelled(work)
                .await
                .ok_or_else(|| "MCP session closed".to_owned())?
        })
    }

    pub(crate) fn cancel_on_drop(&self) -> DropGuard {
        self.stop.clone().drop_guard()
    }

    pub(crate) async fn shutdown(&self) {
        // Dropping an incomplete publication fences its manager; only do this
        // for a terminal session. Drain the futures (including stdio children)
        // before acknowledging close, without taking any publication locks.
        self.stop.cancel();
        self.tasks.close();
        self.tasks.wait().await;
    }
}
