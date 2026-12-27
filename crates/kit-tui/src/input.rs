//! Single-owner terminal input. Create only after capability queries finish;
//! drop (and join) before restoring the terminal or handing stdin to a child.
//! The join is bounded: a reader stuck on a hung-up terminal is detached.
//! Image/keyboard capability queries may read synchronously during setup, before
//! this owner exists. During its lifetime the UI only consumes the bounded queue:
//! it never polls the OS input reader or acquires crossterm's input lock.
use std::{
    io,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc::{self as exit, RecvTimeoutError},
    },
    task::{Context, Poll},
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use crossterm::event::{self, Event};
use futures_util::Stream;
use tokio::sync::mpsc;

/// A stopped reader returns within one poll interval. On a terminal that hung
/// up, crossterm's poll retries the dead descriptor forever and never returns,
/// so teardown abandons the reader after this long instead of joining it.
const JOIN_TIMEOUT: Duration = Duration::from_secs(2);

/// Capture time on the reader thread: drawing or session setup can delay dispatch.
pub(super) struct Input {
    pub event: Event,
    pub arrived: Instant,
}

impl From<Event> for Input {
    fn from(event: Event) -> Self {
        Self {
            event,
            arrived: Instant::now(),
        }
    }
}

pub(super) struct Events {
    receiver: mpsc::Receiver<io::Result<Input>>,
    stopped: Arc<AtomicBool>,
    reader: Option<JoinHandle<()>>,
    exited: exit::Receiver<()>,
}

impl Events {
    pub(super) fn new() -> io::Result<Self> {
        let (sender, receiver) = mpsc::channel(256);
        let stopped = Arc::new(AtomicBool::new(false));
        let reader_stopped = Arc::clone(&stopped);
        let (exiting, exited) = exit::channel();
        let reader = thread::Builder::new()
            .name("kit-terminal-input".into())
            .spawn(move || {
                // Dropped when this thread returns or unwinds; never sent on.
                let _exiting = exiting;
                // No other EventStream or synchronous reader may coexist with this owner.
                // poll and read always execute on this same OS thread.
                // A full queue can stall this reader in the middle of an
                // unbracketed paste. Only time spent reading separates keys.
                let mut backpressure = Duration::ZERO;
                while !reader_stopped.load(Ordering::Acquire) {
                    let event = match event::poll(Duration::from_millis(25)) {
                        Ok(false) => continue,
                        Ok(true) => {
                            if reader_stopped.load(Ordering::Acquire) {
                                break;
                            }
                            event::read().map(|event| Input {
                                event,
                                arrived: Instant::now() - backpressure,
                            })
                        }
                        Err(error) => Err(error),
                    };
                    let failed = event.is_err();
                    if reader_stopped.load(Ordering::Acquire) {
                        break;
                    }
                    match sender.try_send(event) {
                        Ok(()) => {}
                        Err(mpsc::error::TrySendError::Closed(_)) => break,
                        Err(mpsc::error::TrySendError::Full(event)) => {
                            let start = Instant::now();
                            if sender.blocking_send(event).is_err() {
                                break;
                            }
                            backpressure += start.elapsed();
                        }
                    }
                    if failed {
                        break;
                    }
                }
            })?;
        Ok(Self {
            receiver,
            stopped,
            reader: Some(reader),
            exited,
        })
    }

    pub(super) fn timed(self) -> TimedEvents {
        TimedEvents(self)
    }

    pub(super) fn try_next(&mut self) -> Option<io::Result<Input>> {
        self.receiver.try_recv().ok()
    }
}

// Login and startup pickers only need the raw event.
impl Stream for Events {
    type Item = io::Result<Event>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.get_mut()
            .receiver
            .poll_recv(cx)
            .map(|item| item.map(|result| result.map(|input| input.event)))
    }
}

pub(super) struct TimedEvents(Events);

impl TimedEvents {
    pub(super) fn try_next(&mut self) -> Option<io::Result<Input>> {
        self.0.try_next()
    }
}

impl Stream for TimedEvents {
    type Item = io::Result<Input>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.get_mut().0.receiver.poll_recv(cx)
    }
}

impl Drop for Events {
    fn drop(&mut self) {
        // Drop is the sole stop writer. Closing first wakes a sender blocked on
        // bounded-channel capacity; the flag bounds an idle reader's next poll.
        // Joining hands exclusive terminal ownership back to auth/teardown.
        self.receiver.close();
        self.stopped.store(true, Ordering::Release);
        if let Some(reader) = self.reader.take() {
            // A reader that outlives the timeout is stuck inside crossterm,
            // in practice on a dead terminal with no input left to steal.
            // Waiting would keep the process alive and spinning after its
            // terminal closed. Detach it so the process can exit.
            if self.exited.recv_timeout(JOIN_TIMEOUT) == Err(RecvTimeoutError::Timeout) {
                return;
            }
            // A worker panic is already reported by the panic hook and closes
            // the stream. Never turn cleanup (possibly unwinding) into a panic.
            let _ = reader.join();
        }
    }
}

#[cfg(all(test, unix))]
#[path = "input_tests.rs"]
mod tests;
