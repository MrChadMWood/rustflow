//! Shared Linux caller transport for the private provider wire protocols.
use rustix::{
    event::{PollFd, PollFlags, Timespec, poll},
    fd::{AsFd, OwnedFd},
    fs::{self, FileType, OFlags, SealFlags},
    io::{Errno, FdFlags, fcntl_getfd},
    net::{
        self, AddressFamily, RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, ReturnFlags,
        SocketAddrUnix, SocketFlags, SocketType,
    },
};
use std::{
    fs::File,
    io::{BufRead, BufReader, IoSliceMut},
    mem::MaybeUninit,
    path::Path,
    time::Instant,
};

pub(super) const MAX_BYTES: u64 = 5_000_000_000;
pub(super) const MAX_VERSION: usize = 1024;
pub(super) const REQUEST_HEADER: usize = 44;
pub(super) const REPLY_HEADER: usize = 5;

#[derive(Debug)]
pub(super) struct Refused;

/// Independently provisioned roles in the same trusted Linux UID and PID namespaces.
pub struct ProviderRoles {
    pub provider_uid: u32,
    pub caller_uid: u32,
    pub task_uid: u32,
}

pub(super) struct Endpoint {
    address: SocketAddrUnix,
    roles: ProviderRoles,
    pub(super) workspace: String,
    pub(super) bucket: String,
}

impl Endpoint {
    pub(super) fn new(
        path: &Path,
        roles: ProviderRoles,
        workspace: &str,
        bucket: &str,
    ) -> Result<Self, Refused> {
        let ProviderRoles {
            provider_uid,
            caller_uid,
            task_uid,
        } = roles;
        if !path.is_absolute()
            || [provider_uid, caller_uid, task_uid]
                .iter()
                .any(|uid| matches!(*uid, 0 | u32::MAX))
            || provider_uid == caller_uid
            || provider_uid == task_uid
            || caller_uid == task_uid
        {
            return Err(Refused);
        }
        Ok(Self {
            address: SocketAddrUnix::new(path).map_err(|_| Refused)?,
            roles,
            workspace: workspace.to_owned(),
            bucket: bucket.to_owned(),
        })
    }

    pub(super) fn matches(&self, workspace: &str, bucket: &str) -> bool {
        self.workspace == workspace && self.bucket == bucket
    }

    pub(super) fn connect(&self, deadline: Instant) -> Result<OwnedFd, Refused> {
        before(deadline)?;
        check_local_uid(self.roles.caller_uid)?;
        // A fresh, privately owned socket never enables SO_PASSCRED,
        // SO_PASSPIDFD or other ancillary delivery options. In particular rustix
        // cannot take ownership of SCM_PIDFD; the kernel must not attach one.
        let socket = net::socket_with(
            AddressFamily::UNIX,
            SocketType::SEQPACKET,
            SocketFlags::NONBLOCK | SocketFlags::CLOEXEC,
            None,
        )
        .map_err(|_| Refused)?;
        before(deadline)?;
        // Linux pathname Unix seqpacket connect succeeds immediately or fails
        // (including EAGAIN on a full backlog). Do not repeat connect.
        net::connect(&socket, &self.address).map_err(|_| Refused)?;
        let peer = net::sockopt::socket_peercred(&socket).map_err(|_| Refused)?;
        if peer.pid.as_raw_pid() <= 0 || peer.uid.as_raw() != self.roles.provider_uid {
            return Err(Refused);
        }
        before(deadline)?;
        Ok(socket)
    }
}

fn check_local_uid(expected: u32) -> Result<(), Refused> {
    // rustix has no getresuid. The kernel's per-thread proc status exposes
    // real, effective, saved and filesystem UIDs, in that order.
    let status = File::open("/proc/thread-self/status").map_err(|_| Refused)?;
    for line in BufReader::new(status).lines() {
        let line = line.map_err(|_| Refused)?;
        if let Some(value) = line.strip_prefix("Uid:") {
            let mut uids = value.split_ascii_whitespace();
            return if (0..3).all(|_| uids.next().and_then(|uid| uid.parse().ok()) == Some(expected))
            {
                Ok(())
            } else {
                Err(Refused)
            };
        }
    }
    Err(Refused)
}

pub(super) fn request_header(
    magic: &[u8; 4],
    digest: &str,
    count: u64,
) -> Result<[u8; REQUEST_HEADER], Refused> {
    let hex = digest.strip_prefix("sha256:").ok_or(Refused)?.as_bytes();
    if hex.len() != 64 || count > MAX_BYTES {
        return Err(Refused);
    }
    fn digit(byte: u8) -> Result<u8, Refused> {
        match byte {
            b'0'..=b'9' => Ok(byte - b'0'),
            b'a'..=b'f' => Ok(byte - b'a' + 10),
            _ => Err(Refused),
        }
    }
    let mut packet = [0; REQUEST_HEADER];
    packet[..4].copy_from_slice(magic);
    for (pair, byte) in hex.as_chunks::<2>().0.iter().zip(&mut packet[4..36]) {
        *byte = (digit(pair[0])? << 4) | digit(pair[1])?;
    }
    packet[36..].copy_from_slice(&count.to_be_bytes());
    Ok(packet)
}

pub(super) fn before(deadline: Instant) -> Result<(), Refused> {
    if Instant::now() >= deadline {
        return Err(Refused);
    }
    Ok(())
}

pub(super) fn socket_io<T>(
    socket: &OwnedFd,
    interest: PollFlags,
    deadline: Instant,
    mut operation: impl FnMut() -> rustix::io::Result<T>,
) -> Result<T, Refused> {
    loop {
        before(deadline)?;
        match operation() {
            Ok(result) => return Ok(result), // receive owns ancillary data before any further check
            Err(Errno::INTR) => continue,
            Err(Errno::AGAIN) => {}
            Err(_) => return Err(Refused),
        }
        loop {
            let remaining = deadline
                .checked_duration_since(Instant::now())
                .filter(|remaining| !remaining.is_zero())
                .ok_or(Refused)?;
            let timeout = Timespec::try_from(remaining).map_err(|_| Refused)?;
            let mut fds = [PollFd::new(socket, interest)];
            match poll(&mut fds, Some(&timeout)) {
                Ok(1) if fds[0].revents().contains(interest) => break,
                Err(Errno::INTR) => continue,
                _ => return Err(Refused),
            }
        }
    }
}

pub(super) fn receive_packet<'a>(
    socket: &OwnedFd,
    packet: &'a mut [u8; REPLY_HEADER + MAX_VERSION],
    deadline: Instant,
) -> Result<(&'a [u8], Option<OwnedFd>), Refused> {
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
    let mut ancillary = RecvAncillaryBuffer::new(&mut space);
    let msg = socket_io(socket, PollFlags::IN, deadline, || {
        net::recvmsg(
            socket,
            &mut [IoSliceMut::new(packet)],
            &mut ancillary,
            RecvFlags::CMSG_CLOEXEC,
        )
    })?;

    // On any early return the buffer and rights iterators close the fds they
    // still own, including rights installed on a truncated receive.
    before(deadline)?;
    if msg
        .flags
        .intersects(ReturnFlags::TRUNC | ReturnFlags::CTRUNC)
    {
        return Err(Refused);
    }
    let mut descriptor = None;
    let mut unexpected = false;
    for message in ancillary.drain() {
        match message {
            RecvAncillaryMessage::ScmRights(mut rights)
                if descriptor.is_none() && rights.len() == 1 =>
            {
                descriptor = rights.next();
            }
            _ => unexpected = true,
        }
    }
    if unexpected {
        return Err(Refused);
    }
    Ok((packet.get(..msg.bytes).ok_or(Refused)?, descriptor))
}

pub(super) fn check_descriptor(fd: impl AsFd, count: u64) -> Result<(), Refused> {
    let immutable = SealFlags::WRITE | SealFlags::SHRINK | SealFlags::GROW;
    if !fs::fcntl_get_seals(&fd)
        .map_err(|_| Refused)?
        .contains(immutable)
    {
        return Err(Refused);
    }
    // Stat after the irreversible seals; the sender cannot race a resize.
    let info = fs::fstat(&fd).map_err(|_| Refused)?;
    let flags = fs::fcntl_getfl(&fd).map_err(|_| Refused)?;
    if FileType::from_raw_mode(info.st_mode) != FileType::RegularFile
        || u64::try_from(info.st_size) != Ok(count)
        || info.st_nlink != 0
        || info.st_mode & 0o077 != 0
        || flags.contains(OFlags::PATH)
        || !matches!(flags & OFlags::ACCMODE, OFlags::RDONLY | OFlags::RDWR)
        || !fcntl_getfd(&fd)
            .map_err(|_| Refused)?
            .contains(FdFlags::CLOEXEC)
    {
        return Err(Refused);
    }
    Ok(())
}

#[cfg(test)]
pub(super) mod test_support;
