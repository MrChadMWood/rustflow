//! Private one-shot, receipt-only endpoint. The request is a fixed identity,
//! not an operation, database path or arbitrary receipt query.
use super::{Binding, CONFIG, UNCONFIRMED, destination};
use flow_model::{Error, native_consumption::ConsumptionConfirmation};
use flow_runtime::operator_recovery::unix_inbox::endpoint_mode;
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

pub(super) fn private_endpoint(path: &Path, uid: u32) -> Result<(), Error> {
    if endpoint_mode(path, uid).ok() == Some(0o600) {
        Ok(())
    } else {
        Err(CONFIG)
    }
}

/// Serve the one provisioned binding, with no access to the native store,
/// input bytes, or merge writer.
pub(super) fn serve(
    path: &Path,
    uid: u32,
    binding: &Binding,
    reader: &destination::OriginalReader,
) -> Result<(), Error> {
    private_endpoint(path, uid)?;
    // Never adopt or remove a preexisting socket.
    let listener = UnixListener::bind(path).map_err(|_| CONFIG)?;
    let result = (|| {
        fs::set_permissions(path, fs::Permissions::from_mode(0o600)).map_err(|_| CONFIG)?;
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
        let (mut stream, _) = listener.accept().map_err(|_| UNCONFIRMED)?;
        if !socket_peercred(&stream).is_ok_and(|c| c.uid.as_raw() == uid) {
            return Err(UNCONFIRMED);
        }
        let mut request = [0; 72]; // sha256: + 64 hex digits + one overflow byte
        if frame(&mut stream, &mut request)? != binding.identity.as_bytes() {
            return Err(UNCONFIRMED);
        }
        let receipt = reader.read(binding)?.canonical_json();
        write(&mut stream, receipt.as_bytes())
    })();
    let _ = fs::remove_file(path);
    result
}

pub(super) fn lookup(
    path: &Path,
    uid: u32,
    binding: &Binding,
) -> Result<ConsumptionConfirmation, Error> {
    private_endpoint(path, uid)?;
    let metadata = fs::symlink_metadata(path).map_err(|_| UNCONFIRMED)?;
    if !metadata.file_type().is_socket()
        || metadata.uid() != uid
        || metadata.mode() & 0o7777 != 0o600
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
    if !socket_peercred(&fd).is_ok_and(|c| c.uid.as_raw() == uid) {
        return Err(UNCONFIRMED);
    }
    let mut stream = UnixStream::from(fd);
    stream.set_nonblocking(false).map_err(|_| UNCONFIRMED)?;
    write(&mut stream, binding.identity.as_bytes())?;
    let mut reply = [0; MAX_RECEIPT + 1];
    let raw = std::str::from_utf8(frame(&mut stream, &mut reply)?).map_err(|_| UNCONFIRMED)?;
    destination::parse_confirmation(binding, raw)
}

fn frame<'a>(stream: &mut UnixStream, buf: &'a mut [u8]) -> Result<&'a [u8], Error> {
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

fn write(stream: &mut UnixStream, mut bytes: &[u8]) -> Result<(), Error> {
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

fn remaining(deadline: Instant) -> Result<Duration, Error> {
    let time = deadline.saturating_duration_since(Instant::now());
    if time.is_zero() {
        Err(UNCONFIRMED)
    } else {
        Ok(time)
    }
}
