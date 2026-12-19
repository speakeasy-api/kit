#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
use super::*;
use std::{io::Read, time::Duration};

#[cfg(unix)]
#[test]
fn diagnostics_are_written_as_whole_lines() {
    let (writer, mut reader) = std::os::unix::net::UnixStream::pair().unwrap();
    reader
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let transport = Transport::start(writer, 2).unwrap();
    transport.publish_line("child diagnostic");
    drop(transport);
    let mut wire = String::new();
    reader.read_to_string(&mut wire).unwrap();
    assert_eq!(wire, "child diagnostic\n");
}

#[cfg(unix)]
#[test]
fn oversized_diagnostics_truncate_without_disabling_later_errors() {
    let (writer, mut reader) = std::os::unix::net::UnixStream::pair().unwrap();
    reader
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let transport = Transport::start(writer, 4).unwrap();
    transport.publish_line(&"é".repeat(MAX_FRAME_BYTES));
    transport.publish_line("later child error");
    drop(transport);
    let mut wire = String::new();
    reader.read_to_string(&mut wire).unwrap();
    let (first, rest) = wire.split_once('\n').unwrap();
    assert!(first.ends_with(" [truncated]"));
    assert!(first.len() < MAX_FRAME_BYTES);
    assert_eq!(rest, "later child error\n");
}

#[test]
fn diagnostic_queue_overflow_reports_loss_and_keeps_publishing() {
    let (sender, receiver) = mpsc::sync_channel(1);
    let transport = Transport {
        sender,
        diagnostics_lost: Arc::new(AtomicBool::new(false)),
    };
    transport.publish_line("first");
    transport.publish_line("dropped");
    assert!(transport.diagnostics_lost.load(Ordering::Acquire));
    assert_eq!(receiver.recv().unwrap(), b"first\n");
    transport.publish_line("later child error");
    let diagnostics_lost = transport.diagnostics_lost.clone();
    drop(transport);
    let mut wire = Vec::new();
    write_loop(&mut wire, receiver, &diagnostics_lost).unwrap();
    let wire = String::from_utf8(wire).unwrap();
    assert!(wire.contains("some child diagnostics were dropped\n"));
    assert!(wire.contains("later child error\n"));
}
