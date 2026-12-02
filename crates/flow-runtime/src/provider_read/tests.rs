use super::*;
use rustix::{
    fs::{MemfdFlags, Mode, SeekFrom},
    net::{SendAncillaryBuffer, SendAncillaryMessage},
};
use std::{io::IoSlice, os::fd::AsRawFd, time::Duration};

const SEALS: SealFlags = SealFlags::WRITE
    .union(SealFlags::GROW)
    .union(SealFlags::SHRINK);

fn pair() -> (OwnedFd, OwnedFd) {
    net::socketpair(
        AddressFamily::UNIX,
        SocketType::SEQPACKET,
        SocketFlags::CLOEXEC | SocketFlags::NONBLOCK,
        None,
    )
    .unwrap()
}

fn sealed(name: &str, mode: u32, seals: SealFlags) -> OwnedFd {
    let fd = fs::memfd_create(name, MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING).unwrap();
    fs::fchmod(&fd, Mode::from_raw_mode(mode)).unwrap();
    assert_eq!(rustix::io::write(&fd, b"body").unwrap(), 4);
    fs::fcntl_add_seals(&fd, seals).unwrap();
    fd // shared offset is at EOF, not zero
}

fn send_packet(socket: &OwnedFd, data: &[u8], fds: &[&OwnedFd]) {
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(16))];
    let mut ancillary = SendAncillaryBuffer::new(&mut space);
    let fds: Vec<_> = fds.iter().map(|fd| fd.as_fd()).collect();
    if !fds.is_empty() {
        assert!(ancillary.push(SendAncillaryMessage::ScmRights(&fds)));
    }
    assert_eq!(
        net::sendmsg(
            socket,
            &[IoSlice::new(data)],
            &mut ancillary,
            SendFlags::NOSIGNAL
        )
        .unwrap(),
        data.len()
    );
}

fn fd_count(name: &str) -> usize {
    let target = format!("/memfd:{name} (deleted)");
    std::fs::read_dir("/proc/self/fd")
        .unwrap()
        .filter_map(|entry| std::fs::read_link(entry.unwrap().path()).ok())
        .filter(|fd| fd == Path::new(&target))
        .count()
}

fn soon() -> Instant {
    Instant::now() + Duration::from_secs(2)
}

#[test]
fn positional_body_keeps_sole_received_fd_private_until_drop() {
    let (caller, provider) = pair();
    let name = "native-rfg-positional";
    let fd = sealed(name, 0o600, SEALS);
    send_packet(&provider, b"RFG2Dexact", &[&fd]);
    let mut read = receive(&caller, "exact", 4, soon()).unwrap();
    assert_eq!(read.returned_version_id.as_deref(), Some("exact"));
    assert_eq!(fd_count(name), 2);
    assert!(
        fcntl_getfd(&read.body.file)
            .unwrap()
            .contains(FdFlags::CLOEXEC)
    );
    let mut bytes = Vec::new();
    read.body.read_to_end(&mut bytes).unwrap();
    assert_eq!(bytes, b"body");
    assert_eq!(fs::seek(&fd, SeekFrom::Current(0)).unwrap(), 4);
    drop(read);
    assert_eq!(fd_count(name), 1);
}

#[test]
fn malformed_packets_and_excess_rights_leave_no_received_descriptors() {
    let name = "native-rfg-invalid";
    let fd = sealed(name, 0o600, SEALS);
    let oversized = [b'x'; REPLY_HEADER + MAX_VERSION + 1];
    for (packet, rights) in [
        (&b"RFG2Dexact"[..], 0),
        (b"RFG2Dwrong", 1),
        (b"RFG2Dexact", 2),
        (b"RFG2Dexact", 16),
        (b"RFG2M", 1),
        (b"RFG2Mx", 0),
        (b"RFG2U", 0),
        (b"RFR1Sexact", 1),
        (oversized.as_slice(), 1),
    ] {
        let (caller, provider) = pair();
        send_packet(&provider, packet, &vec![&fd; rights]);
        assert!(matches!(
            receive(&caller, "exact", 4, soon()),
            Err(UNVERIFIED)
        ));
        assert_eq!(fd_count(name), 1);
    }

    let (caller, provider) = pair();
    net::sockopt::set_socket_passcred(&caller, true).unwrap(); // not enabled in production
    send_packet(&provider, b"RFG2M", &[]);
    assert!(matches!(
        receive(&caller, "exact", 4, soon()),
        Err(UNVERIFIED)
    ));

    let (caller, provider) = pair();
    send_packet(&provider, b"RFG2M", &[]);
    assert!(matches!(
        receive(&caller, "exact", 4, soon()),
        Err(S3VersionReadError::MissingVersion)
    ));
}

#[test]
fn invalid_descriptor_is_refused_and_closed() {
    let name = "native-rfg-descriptor";
    let frozen = sealed(name, 0o600, SEALS);
    let partial = sealed(name, 0o600, SEALS.difference(SealFlags::WRITE));
    let public = sealed(name, 0o644, SEALS);
    let path = format!("/proc/self/fd/{}", frozen.as_raw_fd());
    let writeonly = fs::open(&path, OFlags::WRONLY | OFlags::CLOEXEC, Mode::empty()).unwrap();
    let pathonly = fs::open(&path, OFlags::PATH | OFlags::CLOEXEC, Mode::empty()).unwrap();
    let start = fd_count(name);
    for (fd, count) in [
        (&frozen, 5),
        (&partial, 4),
        (&public, 4),
        (&writeonly, 4),
        (&pathonly, 4),
    ] {
        let (caller, provider) = pair();
        send_packet(&provider, b"RFG2Dexact", &[fd]);
        assert!(matches!(
            receive(&caller, "exact", count, soon()),
            Err(UNVERIFIED)
        ));
        assert_eq!(fd_count(name), start);
    }
}

#[test]
fn one_deadline_bounds_socket_io_and_late_packets_are_refused() {
    let (caller, provider) = pair();
    // Fill the send queue; wait for writability only up to the deadline.
    loop {
        match net::send(&caller, &[0; 1024], SendFlags::NOSIGNAL) {
            Ok(1024) => (),
            Err(Errno::AGAIN) => break,
            other => panic!("unexpected send result: {other:?}"),
        }
    }
    let deadline = Instant::now() + Duration::from_millis(30);
    let result = socket_io(&caller, PollFlags::OUT, deadline, || {
        net::send(&caller, b"RFG1", SendFlags::NOSIGNAL)
    });
    assert!(matches!(result, Err(UNVERIFIED)));
    assert!(Instant::now() >= deadline);
    assert!(Instant::now() < deadline + Duration::from_secs(2));
    send_packet(&provider, b"RFG2M", &[]);
    assert!(matches!(
        receive(&caller, "exact", 4, deadline),
        Err(UNVERIFIED)
    ));

    let (caller, _provider) = pair();
    let deadline = Instant::now() + Duration::from_millis(30);
    assert!(matches!(
        receive(&caller, "exact", 4, deadline),
        Err(UNVERIFIED)
    ));
    assert!(Instant::now() >= deadline);
    assert!(Instant::now() < deadline + Duration::from_secs(2));
}
