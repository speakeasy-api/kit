//! One process-owned blocking stderr writer, never joined by an execution future.
//! Publication is bounded and nonblocking, including cancellation/Drop paths.
use std::{
    io::{self, Write},
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, Ordering},
        mpsc::{self, Receiver, SyncSender},
    },
};

const CAPACITY: usize = 256;
const MAX_FRAME_BYTES: usize = 16 * 1024;

#[derive(Clone)]
pub(crate) struct Transport {
    sender: SyncSender<Vec<u8>>,
    diagnostics_lost: Arc<AtomicBool>,
}
impl Transport {
    /// A concrete owned IO boundary; production uses stderr, tests may use a pipe.
    pub(crate) fn start(writer: impl Write + Send + 'static, capacity: usize) -> io::Result<Self> {
        let (sender, receiver) = mpsc::sync_channel(capacity);
        let diagnostics_lost = Arc::new(AtomicBool::new(false));
        let worker_loss = diagnostics_lost.clone();
        std::thread::Builder::new()
            .name("kit-diagnostics".into())
            .spawn(move || {
                let _ = write_loop(writer, receiver, &worker_loss);
            })?;
        Ok(Self {
            sender,
            diagnostics_lost,
        })
    }

    pub(crate) fn publish_line(&self, line: &str) {
        const TRUNCATED: &str = " [truncated]";
        let mut frame = Vec::with_capacity(line.len().saturating_add(1).min(MAX_FRAME_BYTES));
        if line.len() >= MAX_FRAME_BYTES {
            let end = line.floor_char_boundary(MAX_FRAME_BYTES - TRUNCATED.len() - 1);
            frame.extend_from_slice(&line.as_bytes()[..end]);
            frame.extend_from_slice(TRUNCATED.as_bytes());
        } else {
            frame.extend_from_slice(line.as_bytes());
        }
        frame.push(b'\n');
        if self.sender.try_send(frame).is_err() {
            self.diagnostics_lost.store(true, Ordering::Release);
        }
    }
}

pub(crate) fn global() -> Option<&'static Transport> {
    static TRANSPORT: OnceLock<Option<Transport>> = OnceLock::new();
    TRANSPORT
        .get_or_init(|| Transport::start(std::io::stderr(), CAPACITY).ok())
        .as_ref()
}

fn write_loop(
    mut writer: impl Write,
    receiver: Receiver<Vec<u8>>,
    diagnostics_lost: &AtomicBool,
) -> io::Result<()> {
    while let Ok(frame) = receiver.recv() {
        if diagnostics_lost.swap(false, Ordering::AcqRel) {
            writer.write_all(b"kit: some child diagnostics were dropped\n")?;
        }
        writer.write_all(&frame)?;
    }
    if diagnostics_lost.swap(false, Ordering::AcqRel) {
        writer.write_all(b"kit: some child diagnostics were dropped\n")?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
