//! Static transport only: no native store, archive or catalog publisher.

use super::*;
use flow_model::native_history::OutcomeEvent;
use std::{
    io::{BufRead, BufReader, Write},
    net::{Ipv4Addr, SocketAddr, TcpStream},
    process::{Child, Command, Stdio},
    sync::mpsc,
    thread,
    time::Duration,
};

const WAIT: Duration = Duration::from_secs(5);
const MAX_HEADER: usize = 1024;

struct Server(Child);

impl Server {
    fn start(directory: &Path) -> (Self, SocketAddr) {
        let mut server = Self(
            Command::new("python3")
                .args([
                    "-I",
                    "-B",
                    "-c",
                    "from http.server import HTTPServer, SimpleHTTPRequestHandler\n\
                     with HTTPServer(('127.0.0.1', 0), SimpleHTTPRequestHandler) as server:\n\
                     \x20   print(server.server_port, flush=True)\n\
                     \x20   server.serve_forever()",
                ])
                .current_dir(directory)
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .spawn()
                .unwrap(),
        );
        let stdout = server.0.stdout.take().unwrap();
        let (tx, rx) = mpsc::channel();
        let ready = thread::spawn(move || {
            let mut port = String::new();
            BufReader::new(stdout).read_line(&mut port).unwrap();
            tx.send(port.trim().parse::<u16>()).ok();
        });
        let port = rx.recv_timeout(WAIT).unwrap().unwrap();
        ready.join().unwrap();
        (server, (Ipv4Addr::LOCALHOST, port).into())
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

// Stock Python HTTP/1.0 static origin. Do not follow redirects, retry,
// parse unbounded headers or expose a path back to the native store.
fn get(address: SocketAddr, pin: &ObjectPin) -> Result<Vec<u8>> {
    let mut connection = TcpStream::connect_timeout(&address, WAIT)?;
    connection.set_read_timeout(Some(WAIT))?;
    connection.set_write_timeout(Some(WAIT))?;
    write!(
        connection,
        "GET /{} HTTP/1.0\r\nHost: {address}\r\n\r\n",
        pin.path
    )?;
    let mut response = Vec::new();
    connection
        .take(MAX_HEADER as u64 + pin.size + 1)
        .read_to_end(&mut response)?;
    let start = response
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .map(|end| end + 4)
        .filter(|&start| start <= MAX_HEADER)
        .ok_or(CommandError::Format)?;
    if !response.starts_with(b"HTTP/1.0 200 OK\r\n") {
        return Err(CommandError::Format);
    }
    Ok(response.split_off(start))
}

pub(super) fn check(
    f: &Fixture,
    root_pin: &ObjectPin,
    run: &str,
    expected: (ObjectPin, [ObjectPin; 2], [Vec<OutcomeEvent>; 2]),
) {
    let root: serde_json::Value =
        serde_json::from_slice(&assert_pin(&f.paths.destination, root_pin)).unwrap();
    let path = |value: &serde_json::Value| value["path"].as_str().unwrap().to_owned();
    let index = path(&root["indexes"]["run"][0]["ref"]);
    let index_page: serde_json::Value =
        serde_json::from_slice(&fs::read(f.paths.destination.join(&index)).unwrap()).unwrap();
    let detail = path(&index_page["data"][0]["detail"]);
    let paths = [
        root_pin.path.clone(),
        index,
        detail.clone(),
        path(&root["archives"][0]),
        path(&root["archives"][1]),
    ];

    // Detach verbatim bytes, not a new generation or a second publication.
    // Only these five generation members are exposed, plus a real later
    // head as a decoy. No sidecar, SQLite, archive or control dotfiles.
    let docroot = Scratch::in_dir(f.root.path(), "packed-http");
    for member in paths.iter().map(String::as_str).chain(["catalog-v1.json"]) {
        let dest = docroot.path().join(member);
        fs::create_dir_all(dest.parent().unwrap()).unwrap();
        fs::copy(f.paths.destination.join(member), dest).unwrap();
    }
    let head = fs::read(docroot.path().join("catalog-v1.json")).unwrap();
    assert_ne!(blob_digest(&head), root_pin.sha256);
    let offline = Scratch::in_dir(f.root.path(), "packed-offline");
    for source in [
        &f.paths.native,
        &f.paths.archive,
        &f.paths.control,
        &f.paths.destination,
    ] {
        fs::rename(source, offline.path().join(source.file_name().unwrap())).unwrap();
        assert!(!source.exists());
    }

    let (_server, address) = Server::start(docroot.path());
    let read = || {
        let mut gets = Vec::new();
        let result = static_fixture::read_run_with(root_pin, run, |pin| {
            gets.push(pin.path.clone());
            get(address, pin)
        });
        (result, gets)
    };
    let (result, gets) = read();
    assert_eq!(result.unwrap(), expected);
    assert_eq!(gets, paths);

    // Refusal also travels over GET. Stop at the first bad member, without
    // any partial rows, manifest fallback, head lookup, or native service.
    let detail = docroot.path().join(detail);
    let original = fs::read(&detail).unwrap();
    let mut replacement = original.clone();
    let status = b"Selected packed outcomes only";
    let offset = original
        .windows(status.len())
        .position(|bytes| bytes == status)
        .unwrap();
    replacement[offset] = b's';
    fs::remove_file(&detail).unwrap();
    let (result, gets) = read();
    assert!(matches!(result, Err(CommandError::Format)), "{result:?}");
    assert_eq!(gets, paths[..3]);

    fs::write(&detail, replacement).unwrap();
    let (result, gets) = read();
    assert!(
        matches!(result, Err(CommandError::Rejected(Rejection::Invalid))),
        "{result:?}"
    );
    assert_eq!(gets, paths[..3]);

    fs::write(&detail, original).unwrap();
    let (result, gets) = read();
    assert_eq!(result.unwrap(), expected);
    assert_eq!(gets, paths);
    assert_eq!(
        fs::read(docroot.path().join("catalog-v1.json")).unwrap(),
        head
    );
}
