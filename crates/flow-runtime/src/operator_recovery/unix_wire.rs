//! Bounded I/O for private, one-shot operator sockets.
use super::unix_inbox::endpoint_mode;
use rustix::net::{
    AddressFamily, SocketAddrUnix, SocketFlags, SocketType, connect, socket_with, sockopt,
};
use std::{
    fs,
    io::{self, Read, Write},
    net::Shutdown,
    os::unix::{
        fs::{FileTypeExt, MetadataExt},
        net::UnixStream,
    },
    path::Path,
    time::{Duration, Instant},
};

pub(super) const IO_TIMEOUT: Duration = Duration::from_secs(2);
pub(super) const REPLY_TIMEOUT: Duration = Duration::from_secs(20);

pub(super) enum ConnectError {
    PeerMismatch,
    Unconfirmed,
}

pub(super) fn connect_private(path: &Path, server_uid: u32) -> Result<UnixStream, ConnectError> {
    use ConnectError::*;
    let mode = endpoint_mode(path, server_uid).map_err(|_| Unconfirmed)?;
    let metadata = fs::symlink_metadata(path).map_err(|_| Unconfirmed)?;
    if !metadata.file_type().is_socket()
        || metadata.uid() != server_uid
        || metadata.mode() & 0o7777 != mode
    {
        return Err(Unconfirmed);
    }
    let address = SocketAddrUnix::new(path).map_err(|_| Unconfirmed)?;
    // Do not block or retry when the listener backlog is full.
    let fd = socket_with(
        AddressFamily::UNIX,
        SocketType::STREAM,
        SocketFlags::CLOEXEC | SocketFlags::NONBLOCK,
        None,
    )
    .map_err(|_| Unconfirmed)?;
    connect(&fd, &address).map_err(|_| Unconfirmed)?;
    let peer = sockopt::socket_peercred(&fd).map_err(|_| Unconfirmed)?;
    if peer.uid.as_raw() != server_uid {
        return Err(PeerMismatch);
    }
    let stream = UnixStream::from(fd);
    stream.set_nonblocking(false).map_err(|_| Unconfirmed)?;
    Ok(stream)
}

fn remaining(deadline: Instant) -> io::Result<Duration> {
    let duration = deadline.saturating_duration_since(Instant::now());
    if duration.is_zero() {
        Err(io::ErrorKind::TimedOut.into())
    } else {
        Ok(duration)
    }
}

// Full buffer means oversize; leave one byte beyond the actual limit.
pub(super) fn read_to_eof<'a>(
    stream: &mut UnixStream,
    buffer: &'a mut [u8],
    timeout: Duration,
) -> io::Result<Option<&'a [u8]>> {
    let deadline = Instant::now() + timeout;
    let mut used = 0;
    while used < buffer.len() {
        stream.set_read_timeout(Some(remaining(deadline)?))?;
        match stream.read(&mut buffer[used..]) {
            Ok(0) => return Ok(Some(&buffer[..used])),
            Ok(n) => used += n,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => (),
            Err(error) => return Err(error),
        }
    }
    Ok(None)
}

pub(super) fn write_frame(stream: &mut UnixStream, mut frame: &[u8]) -> io::Result<()> {
    let deadline = Instant::now() + IO_TIMEOUT;
    while !frame.is_empty() {
        stream.set_write_timeout(Some(remaining(deadline)?))?;
        match stream.write(frame) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(n) => frame = &frame[n..],
            Err(error) if error.kind() == io::ErrorKind::Interrupted => (),
            Err(error) => return Err(error),
        }
    }
    stream.shutdown(Shutdown::Write)
}
