//! Test relay: pass replies until one real COMMIT reaches the selected boundary.

use super::fixture::{COMMIT, frame};
use std::{
    io::{self, Write},
    net::Shutdown,
    os::unix::net::{UnixListener, UnixStream},
    path::Path,
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

pub fn hold_commit(
    listener: UnixListener,
    upstream: &Path,
    commit_number: usize,
    held: mpsc::SyncSender<()>,
    closed: mpsc::SyncSender<bool>,
    wait_release: mpsc::Receiver<()>,
) {
    at_commit(
        listener,
        upstream,
        commit_number,
        closed,
        |caller, header| {
            held.send(()).unwrap();
            wait_release.recv_timeout(Duration::from_secs(6)).unwrap();
            // Both replies arrive at the relay but cannot be delivered
            // to a retired local session.
            assert!(caller.write_all(&header).is_err());
        },
    );
}

/// Deliver COMMIT CommandComplete, but withhold the committed ReadyForQuery.
#[allow(
    dead_code,
    reason = "the relay module is shared by multiple test binaries"
)]
pub fn hold_commit_ready(
    listener: UnixListener,
    upstream: &Path,
    commit_number: usize,
    held: mpsc::SyncSender<()>,
    closed: mpsc::SyncSender<bool>,
    wait_release: mpsc::Receiver<()>,
) {
    at_commit(
        listener,
        upstream,
        commit_number,
        closed,
        |caller, header| {
            caller.write_all(&header).unwrap();
            caller.write_all(COMMIT).unwrap();
            held.send(()).unwrap();
            wait_release.recv_timeout(Duration::from_secs(6)).unwrap();
        },
    );
}

/// Deliver neither COMMIT CommandComplete nor the following idle ReadyForQuery.
/// The caller-specific fault/observation runs before the relay closes its sockets.
pub fn at_commit(
    listener: UnixListener,
    upstream: &Path,
    commit_number: usize,
    closed: mpsc::SyncSender<bool>,
    after_commit: impl FnOnce(&mut UnixStream, [u8; 5]),
) {
    at_command(
        listener,
        upstream,
        (COMMIT, b'I', commit_number),
        closed,
        after_commit,
    );
}

/// Withhold a specific simple-query CommandComplete and its ReadyForQuery.
/// `ready` distinguishes a transaction still open (`T`) from idle (`I`).
pub fn at_command(
    listener: UnixListener,
    upstream: &Path,
    target: (&[u8], u8, usize),
    closed: mpsc::SyncSender<bool>,
    after_command: impl FnOnce(&mut UnixStream, [u8; 5]),
) {
    const IO_LIMIT: Duration = Duration::from_secs(6);
    let until = Instant::now() + IO_LIMIT;
    let mut caller = loop {
        match listener.accept() {
            Ok((stream, _)) => break stream,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock && Instant::now() < until => {
                thread::sleep(Duration::from_millis(2));
            }
            Err(e) => panic!("fixture accept: {e}"),
        }
    };
    let mut server = UnixStream::connect(upstream).unwrap();
    for stream in [&caller, &server] {
        stream.set_read_timeout(Some(IO_LIMIT)).unwrap();
        stream.set_write_timeout(Some(IO_LIMIT)).unwrap();
    }
    let mut requests = caller.try_clone().unwrap();
    let mut upstream = server.try_clone().unwrap();
    let (command, ready, occurrence) = target;
    thread::scope(|scope| {
        let pump = scope.spawn(move || {
            let eof = io::copy(&mut requests, &mut upstream).is_ok();
            let _ = closed.send(eof);
        });
        let mut seen = 0;
        let header = loop {
            let (header, body) = frame(&mut server).unwrap();
            if header[0] == b'C' && body == command {
                seen += 1;
                if seen == occurrence {
                    let (ready_header, ready_body) = frame(&mut server).unwrap();
                    assert_eq!(ready_header[0], b'Z');
                    assert_eq!(ready_body, [ready]);
                    break header;
                }
            }
            caller.write_all(&header).unwrap();
            caller.write_all(&body).unwrap();
        };
        after_command(&mut caller, header);
        caller.shutdown(Shutdown::Both).ok();
        server.shutdown(Shutdown::Both).ok();
        pump.join().unwrap();
    });
}
