use super::*;
use rustix::{
    fs::{MemfdFlags, Mode},
    net::{SendAncillaryBuffer, SendAncillaryMessage, SendFlags},
};
use std::{io::IoSlice, time::Duration};

pub(crate) const SEALS: SealFlags = SealFlags::WRITE
    .union(SealFlags::GROW)
    .union(SealFlags::SHRINK);

pub(crate) fn pair() -> (OwnedFd, OwnedFd) {
    net::socketpair(
        AddressFamily::UNIX,
        SocketType::SEQPACKET,
        SocketFlags::CLOEXEC | SocketFlags::NONBLOCK,
        None,
    )
    .unwrap()
}

pub(crate) fn sealed(name: &str, mode: u32, seals: SealFlags) -> OwnedFd {
    let fd = fs::memfd_create(name, MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING).unwrap();
    fs::fchmod(&fd, Mode::from_raw_mode(mode)).unwrap();
    assert_eq!(rustix::io::write(&fd, b"body").unwrap(), 4);
    fs::fcntl_add_seals(&fd, seals).unwrap();
    fd // shared offset is at EOF, not zero
}

pub(crate) fn send_packet(socket: &OwnedFd, data: &[u8], fds: &[&OwnedFd]) {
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

pub(crate) fn fd_count(name: &str) -> usize {
    let target = format!("/memfd:{name} (deleted)");
    std::fs::read_dir("/proc/self/fd")
        .unwrap()
        .filter_map(|entry| std::fs::read_link(entry.unwrap().path()).ok())
        .filter(|fd| fd == Path::new(&target))
        .count()
}

pub(crate) fn soon() -> Instant {
    Instant::now() + Duration::from_secs(2)
}
