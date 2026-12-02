//! Test relay, not a transport: pass replies until one real COMMIT is acknowledged.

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
    thread::scope(|scope| {
        let pump = scope.spawn(move || {
            let eof = io::copy(&mut requests, &mut upstream).is_ok();
            let _ = closed.send(eof);
        });
        let mut commits = 0;
        loop {
            let (header, body) = frame(&mut server).unwrap();
            if header[0] == b'C' && body == COMMIT {
                commits += 1;
                if commits == commit_number {
                    let (ready_header, ready_body) = frame(&mut server).unwrap();
                    assert_eq!(ready_header[0], b'Z');
                    assert_eq!(ready_body, b"I");
                    held.send(()).unwrap();
                    wait_release.recv_timeout(IO_LIMIT).unwrap();
                    // Both replies arrive at the relay but cannot be delivered
                    // to a retired local session.
                    assert!(caller.write_all(&header).is_err());
                    break;
                }
            }
            caller.write_all(&header).unwrap();
            caller.write_all(&body).unwrap();
        }
        caller.shutdown(Shutdown::Both).ok();
        server.shutdown(Shutdown::Both).ok();
        pump.join().unwrap();
    });
}
