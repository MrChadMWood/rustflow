//! One-shot FD delivery on a deployment-owned, connected AF_UNIX seqpacket.

use super::{CleanupOwner, ProviderPermit, Refusal};
use rustix::{
    event::{PollFd, PollFlags, Timespec, poll},
    io::{Errno, FdFlags, fcntl_getfd},
    net::{
        self, AddressFamily, RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, ReturnFlags,
        SendFlags, SocketType, sockopt,
    },
    time::{ClockId, clock_gettime},
};
use std::{
    io::IoSliceMut,
    mem::MaybeUninit,
    os::{
        fd::OwnedFd,
        unix::{fs::MetadataExt, net::UnixStream},
    },
    path::Path,
    time::{Duration, Instant},
};

/// This channel is authorization by exclusive possession, not a listener or
/// identity assertion. Ticket and cutoff correlate with deployment's expected
/// attempt; neither selects endpoints, credentials or an invocation.
pub(in crate::runner) struct ProviderHandoff {
    pub(in crate::runner) rendezvous: OwnedFd,
    pub(in crate::runner) ticket: [u8; 16],
    pub(in crate::runner) cutoff_ns: u64,
}

impl ProviderHandoff {
    #[cfg(any(test, feature = "operator-shared-worker"))]
    pub(in crate::runner) fn deadline(&self) -> Result<Instant, Refusal> {
        cutoff(self.cutoff_ns)
    }

    pub(in crate::runner) fn receive(
        self,
        permit: &mut ProviderPermit<'_>,
        get: &Path,
        put: &Path,
        before: Option<Instant>,
    ) -> Result<Instant, Refusal> {
        permit.check_attach()?;
        // The caller must not replace or refund a lost/invalid handoff. Before
        // any transport, charge its full capacity (no exchange size yet).
        permit.pending.set(Some(permit.peak.bytes));
        let deadline = cutoff(self.cutoff_ns)?;
        let until = before.map_or(deadline, |cap| cap.min(deadline));
        check_socket(&self.rendezvous, SocketType::SEQPACKET)?;
        let mut frame = [0; 28];
        frame[..4].copy_from_slice(b"RFP1");
        frame[4..20].copy_from_slice(&self.ticket);
        frame[20..].copy_from_slice(&self.cutoff_ns.to_be_bytes());
        let sent = socket_io(&self.rendezvous, PollFlags::OUT, until, || {
            net::send(
                &self.rendezvous,
                &frame,
                SendFlags::DONTWAIT | SendFlags::NOSIGNAL,
            )
        })?;
        if sent != frame.len() {
            return Err(Refusal::Unavailable);
        }
        let mut bytes = [0; 44];
        let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
        let mut ancillary = RecvAncillaryBuffer::new(&mut space);
        let message = socket_io(&self.rendezvous, PollFlags::IN, until, || {
            net::recvmsg(
                &self.rendezvous,
                &mut [IoSliceMut::new(&mut bytes)],
                &mut ancillary,
                RecvFlags::CMSG_CLOEXEC | RecvFlags::DONTWAIT,
            )
        })?;
        // The ancillary buffer/iterators own all installed descriptors, even
        // on a malformed or truncated receive.
        if message.bytes != bytes.len()
            || message
                .flags
                .intersects(ReturnFlags::TRUNC | ReturnFlags::CTRUNC)
            || bytes[..28] != frame
            || Instant::now() >= until
        {
            return Err(Refusal::Unavailable);
        }
        let mut messages = ancillary.drain();
        let fd = match messages.next() {
            Some(RecvAncillaryMessage::ScmRights(mut fds)) if fds.len() == 1 => {
                fds.next().ok_or(Refusal::Unavailable)?
            }
            _ => return Err(Refusal::Unavailable),
        };
        if messages.next().is_some() {
            return Err(Refusal::Unavailable);
        }
        check_socket(&fd, SocketType::STREAM)?;
        // Verify the already configured endpoints, not an address supplied by
        // the sender. This also refuses cross-wired owners with the same UID.
        let directory = get
            .parent()
            .filter(|parent| {
                get.file_name().is_some_and(|name| name == "get")
                    && put.file_name().is_some_and(|name| name == "put")
                    && put.parent() == Some(*parent)
            })
            .ok_or(Refusal::Invalid)?;
        let metadata = directory.metadata().map_err(|_| Refusal::Invalid)?;
        if !metadata.is_dir()
            || bytes[28..36] != metadata.dev().to_be_bytes()
            || bytes[36..44] != metadata.ino().to_be_bytes()
        {
            return Err(Refusal::Invalid);
        }
        let owner = CleanupOwner::new(UnixStream::from(fd), get, put, deadline)
            .map_err(|_| Refusal::Invalid)?;
        if Instant::now() >= until {
            return Err(Refusal::Unavailable);
        }
        permit.owner = Some(owner);
        permit.pending.set(None);
        Ok(deadline)
    }
}

fn cutoff(ns: u64) -> Result<Instant, Refusal> {
    // Linux monotonic in the same time namespace. Sampling Instant first
    // shortens rather than extends the original absolute cutoff.
    let base = Instant::now();
    let now = clock_gettime(ClockId::Monotonic);
    let sample = Duration::new(
        now.tv_sec.try_into().map_err(|_| Refusal::Invalid)?,
        now.tv_nsec.try_into().map_err(|_| Refusal::Invalid)?,
    );
    Duration::from_nanos(ns)
        .checked_sub(sample)
        .filter(|remaining| !remaining.is_zero())
        .and_then(|remaining| base.checked_add(remaining))
        .ok_or(Refusal::Unavailable)
}

fn check_socket(fd: &OwnedFd, kind: SocketType) -> Result<(), Refusal> {
    if !fcntl_getfd(fd).is_ok_and(|flags| flags.contains(FdFlags::CLOEXEC))
        || sockopt::socket_type(fd) != Ok(kind)
        || !net::getpeername(fd)
            .is_ok_and(|peer| peer.is_some_and(|peer| peer.address_family() == AddressFamily::UNIX))
    {
        return Err(Refusal::Invalid);
    }
    Ok(())
}

fn socket_io<T>(
    fd: &OwnedFd,
    interest: PollFlags,
    deadline: Instant,
    mut op: impl FnMut() -> rustix::io::Result<T>,
) -> Result<T, Refusal> {
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(Refusal::Unavailable);
        }
        match op() {
            Ok(result) => return Ok(result),
            Err(Errno::INTR) => continue,
            Err(Errno::AGAIN) => {}
            Err(_) => return Err(Refusal::Unavailable),
        }
        let timeout = Timespec::try_from(remaining).map_err(|_| Refusal::Unavailable)?;
        let mut fds = [PollFd::new(fd, interest)];
        match poll(&mut fds, Some(&timeout)) {
            Ok(1) if fds[0].revents().contains(interest) => {}
            Err(Errno::INTR) => {}
            _ => return Err(Refusal::Unavailable),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runner::admission::{Demand, Limits, LocalAdmission, Usage};
    use rustix::net::{
        SendAncillaryBuffer, SendAncillaryMessage, SocketFlags, sendmsg, socketpair,
    };
    use std::{
        io::{IoSlice, Read},
        os::fd::AsFd,
    };

    #[test]
    fn unusable_handoff_retires_reservation_and_disposes_queued_rights() {
        for case in [
            "token",
            "cutoff",
            "directory",
            "missing-right",
            "extra-right",
            "wrong-socket",
            "late",
            "lost",
        ] {
            let pool = LocalAdmission::new(Limits {
                tasks: 1,
                stage_bytes: 100,
                fds: 16,
                providers: 1,
                control_slots: 1,
                control_fds: 1,
                attempt_fds: 2,
                provider_fds: 8,
            })
            .unwrap();
            let demand = Demand {
                local: Usage {
                    slots: 1,
                    ..Usage::default()
                },
                provider_bytes: Some(80),
            };
            let (local, provider) = pool.try_attempt(&demand).unwrap();
            let mut provider = provider.unwrap();
            let (rendezvous, peer) = socketpair(
                AddressFamily::UNIX,
                SocketType::SEQPACKET,
                SocketFlags::CLOEXEC,
                None,
            )
            .unwrap();
            let (control, mut witness) = UnixStream::pair().unwrap();
            let (extra, mut other_witness) = UnixStream::pair().unwrap();
            witness.set_nonblocking(true).unwrap();
            other_witness.set_nonblocking(true).unwrap();
            let now = clock_gettime(ClockId::Monotonic);
            let ns = now.tv_sec as u64 * 1_000_000_000 + now.tv_nsec as u64;
            let cutoff_ns = if case == "late" {
                ns - 1
            } else {
                ns + 2_000_000_000
            };
            let mut frame = [0; 44];
            frame[..4].copy_from_slice(b"RFP1");
            frame[4..20].fill(u8::from(case != "token"));
            frame[20..28].copy_from_slice(&(cutoff_ns + u64::from(case == "cutoff")).to_be_bytes());
            let metadata = Path::new("/").metadata().unwrap();
            frame[28..36].copy_from_slice(&metadata.dev().to_be_bytes());
            frame[36..44]
                .copy_from_slice(&(metadata.ino() ^ u64::from(case == "directory")).to_be_bytes());
            let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(2))];
            let mut ancillary = SendAncillaryBuffer::new(&mut space);
            let rights = match case {
                "missing-right" => vec![],
                "extra-right" => vec![control.as_fd(), extra.as_fd()],
                "wrong-socket" => vec![rendezvous.as_fd()],
                _ => vec![control.as_fd()],
            };
            if !rights.is_empty() {
                assert!(ancillary.push(SendAncillaryMessage::ScmRights(&rights)));
            }
            let peer = if case == "lost" {
                drop(peer);
                None
            } else {
                assert_eq!(
                    sendmsg(
                        &peer,
                        &[IoSlice::new(&frame)],
                        &mut ancillary,
                        SendFlags::NOSIGNAL
                    ),
                    Ok(frame.len())
                );
                Some(peer)
            };
            drop((control, extra));
            let handoff = ProviderHandoff {
                rendezvous,
                ticket: [1; 16],
                cutoff_ns,
            };
            assert!(
                handoff
                    .receive(&mut provider, Path::new("/get"), Path::new("/put"), None)
                    .is_err(),
                "{case}"
            );
            drop(peer);
            // Every sent or retained right is closed. A concurrent test's
            // fork may hold an inherited copy until its exec, so wait for EOF
            // with a bound instead of requiring it immediately.
            for witness in [&mut witness, &mut other_witness] {
                witness.set_nonblocking(false).unwrap();
                witness
                    .set_read_timeout(Some(std::time::Duration::from_secs(5)))
                    .unwrap();
                assert_eq!(witness.read(&mut [0]).unwrap(), 0, "{case}");
            }
            assert_eq!(provider.pending.get(), Some(80));
            drop((provider, local));
            assert!(
                matches!(pool.try_attempt(&demand), Err(Refusal::Saturated)),
                "{case}"
            );
        }
    }
}
