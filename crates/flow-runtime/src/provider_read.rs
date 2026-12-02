//! Trusted, unwired caller for the private Linux exact-version provider IPC.
use flow_model::{Error, artifact_ref::ArtifactRef};
use flow_store::artifact_verification::{S3VersionRead, S3VersionReadError, S3VersionReader};
use rustix::{
    event::{PollFd, PollFlags, Timespec, poll},
    fd::{AsFd, OwnedFd},
    fs::{self, FileType, OFlags, SealFlags},
    io::{Errno, FdFlags, fcntl_getfd},
    net::{
        self, AddressFamily, RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, ReturnFlags,
        SendFlags, SocketAddrUnix, SocketFlags, SocketType,
    },
};
use std::{
    fs::File,
    io::{self, BufRead, BufReader, IoSliceMut, Read},
    mem::MaybeUninit,
    os::unix::fs::FileExt,
    path::Path,
    time::Instant,
};

const MAX_BYTES: u64 = 5_000_000_000;
const MAX_VERSION: usize = 1024;
const REQUEST_HEADER: usize = 44;
const REPLY_HEADER: usize = 5;
const UNVERIFIED: S3VersionReadError = S3VersionReadError::Unverified;

/// Independently provisioned roles in the same trusted Linux UID and PID namespaces.
pub struct ProviderReadRoles {
    pub provider_uid: u32,
    pub caller_uid: u32,
    pub task_uid: u32,
}

/// One deployment-owned pathname and its authenticated workspace/bucket binding.
/// The deployment must protect the pathname and enforce the role separation;
/// the provider behind it must bind the same workspace/bucket, endpoint and
/// expected owner. Neither this configuration nor the reference is a read grant.
pub struct ProviderReadEndpoint {
    address: SocketAddrUnix,
    roles: ProviderReadRoles,
    workspace: String,
    bucket: String,
}

impl ProviderReadEndpoint {
    pub fn new(
        path: &Path,
        roles: ProviderReadRoles,
        workspace: &str,
        bucket: &str,
    ) -> Result<Self, Error> {
        let ProviderReadRoles {
            provider_uid,
            caller_uid,
            task_uid,
        } = roles;
        let invalid = Error("INVALID_PROVIDER_READ_ENDPOINT");
        if !path.is_absolute()
            || [provider_uid, caller_uid, task_uid]
                .iter()
                .any(|uid| matches!(*uid, 0 | u32::MAX))
            || provider_uid == caller_uid
            || provider_uid == task_uid
            || caller_uid == task_uid
        {
            return Err(invalid);
        }
        Ok(Self {
            address: SocketAddrUnix::new(path).map_err(|_| invalid)?,
            roles,
            workspace: workspace.to_owned(),
            bucket: bucket.to_owned(),
        })
    }

    /// Bind an independently selected, trusted reference before any I/O.
    /// Pass this adapter and that reference to the existing configured S3
    /// verifier. The adapter itself only checks transport/descriptor evidence.
    pub fn bind<'a>(
        &'a self,
        reference: &'a ArtifactRef,
    ) -> Result<impl S3VersionReader + 'a, Error> {
        let object = reference
            .s3_object()
            .ok_or(Error("ARTIFACT_BACKEND_MISMATCH"))?;
        if self.workspace != reference.workspace_id() || self.bucket != object.bucket {
            return Err(Error("ARTIFACT_STORAGE_MISMATCH"));
        }
        if reference.byte_count() > MAX_BYTES {
            return Err(Error("RESOURCE_LIMIT"));
        }
        Ok(BoundRead {
            endpoint: self,
            reference,
            key: object.key,
            version: object.version_id,
        })
    }

    fn connect(&self, deadline: Instant) -> Result<OwnedFd, S3VersionReadError> {
        before(deadline)?;
        check_local_uid(self.roles.caller_uid)?;
        let socket = new_socket()?;
        before(deadline)?;
        // Linux pathname Unix seqpacket connect succeeds immediately or fails
        // (including EAGAIN on a full backlog). Do not repeat connect.
        net::connect(&socket, &self.address).map_err(|_| UNVERIFIED)?;
        let peer = net::sockopt::socket_peercred(&socket).map_err(|_| UNVERIFIED)?;
        if peer.pid.as_raw_pid() <= 0 || peer.uid.as_raw() != self.roles.provider_uid {
            return Err(UNVERIFIED);
        }
        before(deadline)?;
        Ok(socket)
    }
}

struct BoundRead<'a> {
    endpoint: &'a ProviderReadEndpoint,
    reference: &'a ArtifactRef,
    key: String,
    version: &'a str,
}

impl S3VersionReader for BoundRead<'_> {
    type Body = PositionalBody;

    fn workspace(&self) -> &str {
        &self.endpoint.workspace
    }

    fn bucket(&self) -> &str {
        &self.endpoint.bucket
    }

    fn get_version(
        &self,
        key: &str,
        version: &str,
        byte_limit: u64,
        deadline: Instant,
    ) -> Result<S3VersionRead<Self::Body>, S3VersionReadError> {
        let count = self.reference.byte_count();
        if key != self.key || version != self.version || count > byte_limit {
            return Err(UNVERIFIED);
        }

        // ArtifactRef already validates lowercase SHA-256 hex and the exact
        // version alphabet (including its length and non-null constraint).
        let mut packet = [0; REQUEST_HEADER + MAX_VERSION];
        packet[..4].copy_from_slice(b"RFG1");
        let hex = &self.reference.blob_digest()["sha256:".len()..];
        for (i, byte) in packet[4..36].iter_mut().enumerate() {
            *byte = u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).map_err(|_| UNVERIFIED)?;
        }
        packet[36..REQUEST_HEADER].copy_from_slice(&count.to_be_bytes());
        let packet = &mut packet[..REQUEST_HEADER + self.version.len()];
        packet[REQUEST_HEADER..].copy_from_slice(self.version.as_bytes());

        let socket = self.endpoint.connect(deadline)?;
        let sent = socket_io(&socket, PollFlags::OUT, deadline, || {
            net::send(&socket, packet, SendFlags::NOSIGNAL)
        })?;
        if sent != packet.len() {
            return Err(UNVERIFIED);
        }
        receive(&socket, self.version, count, deadline)
    }
}

fn new_socket() -> Result<OwnedFd, S3VersionReadError> {
    // A fresh, privately owned socket never enables SO_PASSCRED,
    // SO_PASSPIDFD or other ancillary delivery options. In particular rustix
    // cannot take ownership of SCM_PIDFD; the kernel must not attach one.
    net::socket_with(
        AddressFamily::UNIX,
        SocketType::SEQPACKET,
        SocketFlags::NONBLOCK | SocketFlags::CLOEXEC,
        None,
    )
    .map_err(|_| UNVERIFIED)
}

fn check_local_uid(expected: u32) -> Result<(), S3VersionReadError> {
    // rustix has no getresuid. The kernel's per-thread proc status exposes
    // real, effective, saved and filesystem UIDs, in that order.
    let status = File::open("/proc/thread-self/status").map_err(|_| UNVERIFIED)?;
    for line in BufReader::new(status).lines() {
        let line = line.map_err(|_| UNVERIFIED)?;
        if let Some(value) = line.strip_prefix("Uid:") {
            let mut uids = value.split_ascii_whitespace();
            return if (0..3).all(|_| uids.next().and_then(|uid| uid.parse().ok()) == Some(expected))
            {
                Ok(())
            } else {
                Err(UNVERIFIED)
            };
        }
    }
    Err(UNVERIFIED)
}

fn before(deadline: Instant) -> Result<(), S3VersionReadError> {
    if Instant::now() >= deadline {
        return Err(UNVERIFIED);
    }
    Ok(())
}

fn socket_io<T>(
    socket: &OwnedFd,
    interest: PollFlags,
    deadline: Instant,
    mut operation: impl FnMut() -> rustix::io::Result<T>,
) -> Result<T, S3VersionReadError> {
    loop {
        before(deadline)?;
        match operation() {
            Ok(result) => return Ok(result), // receive owns ancillary data before any further check
            Err(Errno::INTR) => continue,
            Err(Errno::AGAIN) => {}
            Err(_) => return Err(UNVERIFIED),
        }
        loop {
            let remaining = deadline
                .checked_duration_since(Instant::now())
                .filter(|remaining| !remaining.is_zero())
                .ok_or(UNVERIFIED)?;
            let timeout = Timespec::try_from(remaining).map_err(|_| UNVERIFIED)?;
            let mut fds = [PollFd::new(socket, interest)];
            match poll(&mut fds, Some(&timeout)) {
                Ok(1) if fds[0].revents().contains(interest) => break,
                Err(Errno::INTR) => continue,
                _ => return Err(UNVERIFIED),
            }
        }
    }
}

fn receive(
    socket: &OwnedFd,
    version: &str,
    count: u64,
    deadline: Instant,
) -> Result<S3VersionRead<PositionalBody>, S3VersionReadError> {
    let mut packet = [0; REPLY_HEADER + MAX_VERSION];
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
    let mut ancillary = RecvAncillaryBuffer::new(&mut space);
    let msg = socket_io(socket, PollFlags::IN, deadline, || {
        net::recvmsg(
            socket,
            &mut [IoSliceMut::new(&mut packet)],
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
        return Err(UNVERIFIED);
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
        return Err(UNVERIFIED);
    }

    let reply = packet.get(..msg.bytes).ok_or(UNVERIFIED)?;
    if reply == b"RFG2M" && descriptor.is_none() {
        before(deadline)?;
        return Err(S3VersionReadError::MissingVersion);
    }
    let actual = reply.strip_prefix(b"RFG2D").ok_or(UNVERIFIED)?;
    if actual != version.as_bytes() {
        return Err(UNVERIFIED);
    }
    let actual = std::str::from_utf8(actual).map_err(|_| UNVERIFIED)?;
    let descriptor = descriptor.ok_or(UNVERIFIED)?;
    check_descriptor(&descriptor, count)?;
    before(deadline)?;
    Ok(S3VersionRead {
        returned_version_id: Some(actual.to_owned()),
        body: PositionalBody {
            file: descriptor.into(),
            offset: 0,
        },
    })
}

fn check_descriptor(fd: impl AsFd, count: u64) -> Result<(), S3VersionReadError> {
    let immutable = SealFlags::WRITE | SealFlags::SHRINK | SealFlags::GROW;
    if !fs::fcntl_get_seals(&fd)
        .map_err(|_| UNVERIFIED)?
        .contains(immutable)
    {
        return Err(UNVERIFIED);
    }
    // Stat after the irreversible seals; the sender cannot race a resize.
    let info = fs::fstat(&fd).map_err(|_| UNVERIFIED)?;
    let flags = fs::fcntl_getfl(&fd).map_err(|_| UNVERIFIED)?;
    if FileType::from_raw_mode(info.st_mode) != FileType::RegularFile
        || u64::try_from(info.st_size) != Ok(count)
        || info.st_nlink != 0
        || info.st_mode & 0o077 != 0
        || flags.contains(OFlags::PATH)
        || !matches!(flags & OFlags::ACCMODE, OFlags::RDONLY | OFlags::RDWR)
        || !fcntl_getfd(&fd)
            .map_err(|_| UNVERIFIED)?
            .contains(FdFlags::CLOEXEC)
    {
        return Err(UNVERIFIED);
    }
    Ok(())
}

struct PositionalBody {
    file: File,
    offset: u64,
}

impl Read for PositionalBody {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let count = self.file.read_at(buffer, self.offset)?;
        self.offset += count as u64;
        Ok(count)
    }
}

#[cfg(test)]
mod tests;
