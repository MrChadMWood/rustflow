//! Private one-shot, receipt-only endpoint. The request is a fixed identity,
//! not an operation, database path or arbitrary receipt query.
use super::{Binding, CONFIG, UNCONFIRMED, destination};
use flow_model::{Error, native_consumption::ConsumptionConfirmation};
use flow_runtime::{operator_recovery::unix_inbox::endpoint_mode, orders_target::Observation};
use rustix::event::{PollFd, PollFlags, Timespec, poll};
use rustix::net::{
    AddressFamily, SocketAddrUnix, SocketFlags, SocketType, connect, socket_with,
    sockopt::socket_peercred,
};
use std::{
    fs,
    io::{self, Read, Write},
    net::Shutdown,
    os::unix::{
        fs::{FileTypeExt, MetadataExt, PermissionsExt},
        net::{UnixListener, UnixStream},
    },
    path::Path,
    time::{Duration, Instant},
};

pub(super) const MAX_RECEIPT: usize = 4096;
const TIMEOUT: Duration = Duration::from_secs(2);

fn receipt_endpoint(binding: &Binding) -> Result<(), Error> {
    let roles = &binding.roles;
    if endpoint_mode(&roles.receipt_socket, roles.receipt_uid).ok() == Some(0o660) {
        Ok(())
    } else {
        Err(CONFIG)
    }
}

/// Serve the one provisioned binding, with no access to the native store,
/// input bytes, or merge writer.
pub(super) fn serve(binding: &Binding, reader: &destination::OriginalReader) -> Result<(), Error> {
    receipt_endpoint(binding)?;
    let path = &binding.roles.receipt_socket;
    // Never adopt or remove a preexisting socket.
    let listener = UnixListener::bind(path).map_err(|_| CONFIG)?;
    let result = (|| {
        fs::set_permissions(path, fs::Permissions::from_mode(0o660)).map_err(|_| CONFIG)?;
        // Readiness is separate from destination confirmation.
        writeln!(io::stdout().lock(), "ready").map_err(|_| UNCONFIRMED)?;
        let mut ready = [PollFd::new(&listener, PollFlags::IN)];
        let timeout = Timespec {
            tv_sec: 15,
            tv_nsec: 0,
        };
        if poll(&mut ready, Some(&timeout)).map_err(|_| UNCONFIRMED)? != 1 {
            return Err(UNCONFIRMED);
        }
        let (stream, _) = listener.accept().map_err(|_| UNCONFIRMED)?;
        serve_connection(stream, binding, reader)
    })();
    let _ = fs::remove_file(path);
    result
}

pub(super) fn lookup(binding: &Binding) -> Result<ConsumptionConfirmation, Error> {
    let stream = connect_pinned(&binding.roles.receipt_socket, binding.roles.receipt_uid)?;
    request_original(stream, binding)
}

/// Check the filesystem and kernel peer pins before returning a stream.
pub(crate) fn connect_pinned(path: &Path, expected_uid: u32) -> Result<UnixStream, Error> {
    if endpoint_mode(path, expected_uid).ok() != Some(0o660) {
        return Err(CONFIG);
    }
    let metadata = fs::symlink_metadata(path).map_err(|_| UNCONFIRMED)?;
    if !metadata.file_type().is_socket()
        || metadata.uid() != expected_uid
        || metadata.mode() & 0o7777 != 0o660
    {
        return Err(UNCONFIRMED);
    }
    let address = SocketAddrUnix::new(path).map_err(|_| CONFIG)?;
    let fd = socket_with(
        AddressFamily::UNIX,
        SocketType::STREAM,
        SocketFlags::CLOEXEC | SocketFlags::NONBLOCK,
        None,
    )
    .map_err(|_| UNCONFIRMED)?;
    connect(&fd, &address).map_err(|_| UNCONFIRMED)?;
    let stream = UnixStream::from(fd);
    stream.set_nonblocking(false).map_err(|_| UNCONFIRMED)?;
    authenticate(&stream, expected_uid)?;
    Ok(stream)
}

fn request_original(
    mut stream: UnixStream,
    binding: &Binding,
) -> Result<ConsumptionConfirmation, Error> {
    authenticate(&stream, binding.roles.receipt_uid)?;
    write(&mut stream, binding.identity.as_bytes())?;
    read_reply(&mut stream, binding)
}

fn serve_connection(
    mut stream: UnixStream,
    binding: &Binding,
    reader: &destination::OriginalReader,
) -> Result<(), Error> {
    authenticate(&stream, binding.roles.operator_uid)?;
    check_request(&mut stream, &binding.identity)?;
    let (receipt, observation) = reader.read(binding)?;
    let mut reply = receipt.canonical_json();
    if let Some(observation) = observation {
        reply.push('\n');
        reply.push_str(&serde_json::to_string(&observation).map_err(|_| UNCONFIRMED)?);
    }
    write(&mut stream, reply.as_bytes())
}

fn read_reply(
    stream: &mut UnixStream,
    binding: &Binding,
) -> Result<ConsumptionConfirmation, Error> {
    let mut reply = [0; MAX_RECEIPT + 1];
    let raw = std::str::from_utf8(frame(stream, &mut reply)?).map_err(|_| UNCONFIRMED)?;
    if let Some((receipt, proof)) = raw.split_once('\n') {
        let observation: Observation = serde_json::from_str(proof).map_err(|_| UNCONFIRMED)?;
        destination::parse_confirmation(binding, receipt, Some(&observation))
    } else {
        destination::parse_confirmation(binding, raw, None)
    }
}

pub(crate) fn authenticate(fd: impl std::os::fd::AsFd, expected_uid: u32) -> Result<(), Error> {
    if socket_peercred(fd).is_ok_and(|c| c.uid.as_raw() == expected_uid) {
        Ok(())
    } else {
        Err(UNCONFIRMED)
    }
}

fn check_request(stream: &mut UnixStream, identity: &str) -> Result<(), Error> {
    let mut request = [0; 72]; // sha256: + 64 hex digits + one overflow byte
    if frame(stream, &mut request)? == identity.as_bytes() {
        Ok(())
    } else {
        Err(UNCONFIRMED)
    }
}

pub(crate) fn frame<'a>(stream: &mut UnixStream, buf: &'a mut [u8]) -> Result<&'a [u8], Error> {
    let deadline = Instant::now() + TIMEOUT;
    let mut used = 0;
    while used < buf.len() {
        stream
            .set_read_timeout(Some(remaining(deadline)?))
            .map_err(|_| UNCONFIRMED)?;
        match stream.read(&mut buf[used..]) {
            Ok(0) => return Ok(&buf[..used]),
            Ok(n) => used += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => (),
            Err(_) => return Err(UNCONFIRMED),
        }
    }
    Err(UNCONFIRMED)
}

pub(crate) fn write(stream: &mut UnixStream, mut bytes: &[u8]) -> Result<(), Error> {
    let deadline = Instant::now() + TIMEOUT;
    while !bytes.is_empty() {
        stream
            .set_write_timeout(Some(remaining(deadline)?))
            .map_err(|_| UNCONFIRMED)?;
        match stream.write(bytes) {
            Ok(0) => return Err(UNCONFIRMED),
            Ok(n) => bytes = &bytes[n..],
            Err(e) if e.kind() == io::ErrorKind::Interrupted => (),
            Err(_) => return Err(UNCONFIRMED),
        }
    }
    stream.shutdown(Shutdown::Write).map_err(|_| UNCONFIRMED)
}

pub(crate) fn remaining(deadline: Instant) -> Result<Duration, Error> {
    let time = deadline.saturating_duration_since(Instant::now());
    if time.is_zero() {
        Err(UNCONFIRMED)
    } else {
        Ok(time)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::operator::{BindingConfig, Roles};
    use flow_model::{
        identity::blob_digest,
        native_consumption::{ConsumptionScope, ProtectedConsumptionIntent},
    };
    use rusqlite::Connection;
    use serde_json::json;
    use std::{num::NonZeroU64, os::unix::fs::DirBuilderExt, path::PathBuf};

    struct Scratch(PathBuf);
    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    #[ignore = "private credential contract fixture requires a non-root Linux UID"]
    fn exact_original_requires_the_configured_peer_and_binding() {
        let uid = rustix::process::geteuid().as_raw();
        assert_ne!(uid, 0, "the contract fixture runs without root");
        let foreign = if uid == 42_000 { 42_001 } else { 42_000 };
        let root = Scratch(
            std::env::temp_dir()
                .canonicalize()
                .unwrap()
                .join(format!("rf-role-read-{}", std::process::id())),
        );
        fs::DirBuilder::new().mode(0o700).create(&root.0).unwrap();
        fs::set_permissions(&root.0, fs::Permissions::from_mode(0o2750)).unwrap();
        let scope = ConsumptionScope::new("test", "load", "orders", "test-target", NonZeroU64::MIN)
            .unwrap();
        let input = format!("materialization:{}", blob_digest(b"accepted input"));
        let intent: ProtectedConsumptionIntent = serde_json::from_value(json!({
            "scope": scope, "inputs": [input], "selection": blob_digest(b"exact selection"),
            "operation": scope.application_digest(&input).unwrap(),
        }))
        .unwrap();
        let bind = |operator_uid, receipt_uid| {
            BindingConfig {
                version: 2,
                namespace: "test".into(),
                incarnation: "test-deployment".into(),
                run: "run".into(),
                revision: "rev".into(),
                task: "load".into(),
                intent: intent.canonical_json(),
                destination: json!({
                    "adapter": destination::ADAPTER, "destination_scope": scope.digest(),
                    "resource": "orders"
                })
                .to_string(),
                roles: Roles {
                    operator_uid,
                    receipt_uid,
                    receipt_socket: root.0.join("receipt.sock"),
                },
            }
            .bind()
            .unwrap()
        };
        let binding = bind(uid, foreign);
        let client_control = bind(foreign, uid);
        let db = root.0.join("orders.db");
        let conn = Connection::open(&db).unwrap();
        fs::set_permissions(&db, fs::Permissions::from_mode(0o640)).unwrap();
        conn.execute_batch(
            "CREATE TABLE merge_binding (singleton INTEGER PRIMARY KEY, identity TEXT);
             CREATE TABLE orders (id INTEGER PRIMARY KEY, body BLOB NOT NULL);
             CREATE TABLE receipts (operation TEXT PRIMARY KEY, confirmation TEXT NOT NULL);
             INSERT INTO orders VALUES (1, X'6f72646572');",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO merge_binding VALUES (1, ?1)",
            [&binding.identity],
        )
        .unwrap();
        let mut writer = destination::Writer::open(&db, &binding, None, None).unwrap();
        let reader = destination::OriginalReader::open(&db, &binding, None).unwrap();
        assert!(reader.read(&binding).is_err());
        writer.apply(&binding, b"order", || true).unwrap();
        drop(writer);
        let (exact, observation) = reader.read(&binding).unwrap();
        assert!(observation.is_none());
        assert_eq!(exact.changed_rows(), 0);
        assert!(intent.matches_confirmation(&exact));
        let unchanged = fs::read(&db).unwrap();

        // Exercise each end's real SO_PEERCRED check separately. Neither
        // this socketpair nor the SQL open simulates a second UID deployment.
        let (peer, _) = UnixStream::pair().unwrap();
        assert!(authenticate(&peer, binding.roles.operator_uid).is_ok());
        assert_eq!(
            authenticate(&peer, binding.roles.receipt_uid),
            Err(UNCONFIRMED)
        );
        let (client, mut writer_peer) = UnixStream::pair().unwrap();
        write(&mut writer_peer, exact.canonical_json().as_bytes()).unwrap();
        assert_eq!(request_original(client, &binding), Err(UNCONFIRMED));

        let (mut client, server) = UnixStream::pair().unwrap();
        write(&mut client, client_control.identity.as_bytes()).unwrap();
        assert_eq!(
            serve_connection(server, &client_control, &reader),
            Err(UNCONFIRMED)
        );

        let (mut client, server) = UnixStream::pair().unwrap();
        write(&mut client, blob_digest(b"foreign binding").as_bytes()).unwrap();
        assert_eq!(
            serve_connection(server, &binding, &reader),
            Err(UNCONFIRMED)
        );

        let (mut client, server) = UnixStream::pair().unwrap();
        write(&mut client, binding.identity.as_bytes()).unwrap();
        serve_connection(server, &binding, &reader).unwrap();
        assert_eq!(read_reply(&mut client, &binding).unwrap(), exact);

        // Complementary client-only positive: the real UID is now the
        // configured receipt peer and the exact bytes came from the reader
        // above. No attempt to run the configured operator UID in this pair.
        let (client, mut receipt_peer) = UnixStream::pair().unwrap();
        write(&mut receipt_peer, exact.canonical_json().as_bytes()).unwrap();
        assert_eq!(request_original(client, &client_control).unwrap(), exact);
        check_request(&mut receipt_peer, &client_control.identity).unwrap();

        let assertion = ConsumptionConfirmation::for_intent(
            &intent,
            &blob_digest(b"substituted destination receipt"),
            0,
        )
        .unwrap();
        let (client, mut server) = UnixStream::pair().unwrap();
        write(&mut server, assertion.canonical_json().as_bytes()).unwrap();
        assert_eq!(request_original(client, &client_control), Err(UNCONFIRMED));
        assert_eq!(fs::read(&db).unwrap(), unchanged);
    }
}
