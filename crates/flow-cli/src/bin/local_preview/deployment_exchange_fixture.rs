//! Caller side of the mapped fixture only. No public or production launcher.

use super::{Error, RequestWriter, Result, exchange_frames, nonblock};
use rustix::net::{
    self, RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, ReturnFlags, sockopt,
};
#[cfg(test)]
use rustix::net::{AddressFamily, SocketAddrUnix, SocketFlags, SocketType};
use std::{
    fs::File,
    io::{self, IoSliceMut, Read},
    mem::MaybeUninit,
    os::{fd::OwnedFd, unix::net::UnixStream},
    sync::Mutex,
    time::{Duration, Instant},
};

pub(in crate::runner) struct DeploymentExchange(Mutex<Option<[OwnedFd; 4]>>);

impl DeploymentExchange {
    #[cfg(test)]
    pub(in crate::runner) fn receive(address: &str) -> Self {
        let endpoint = net::socket_with(
            AddressFamily::UNIX,
            SocketType::SEQPACKET,
            SocketFlags::CLOEXEC,
            None,
        )
        .unwrap();
        net::connect(
            &endpoint,
            &SocketAddrUnix::new_abstract_name(address.as_bytes()).unwrap(),
        )
        .unwrap();
        Self::receive_connected(endpoint, 0, 0, Duration::from_secs(3)).unwrap()
    }

    pub(in crate::runner) fn receive_connected(
        endpoint: OwnedFd,
        uid: u32,
        gid: u32,
        budget: Duration,
    ) -> Result<Self> {
        let peer = sockopt::socket_peercred(&endpoint).map_err(|_| Error::Child)?;
        if (peer.uid.as_raw(), peer.gid.as_raw()) != (uid, gid) || budget.is_zero() {
            return Err(Error::Child);
        }
        sockopt::set_socket_timeout(&endpoint, sockopt::Timeout::Recv, Some(budget))
            .map_err(|_| Error::Child)?;
        let mut marker = [0];
        let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(4))];
        let mut rights = RecvAncillaryBuffer::new(&mut space);
        let msg = net::recvmsg(
            &endpoint,
            &mut [IoSliceMut::new(&mut marker)],
            &mut rights,
            RecvFlags::CMSG_CLOEXEC,
        )
        .map_err(|_| Error::Child)?;
        if (msg.bytes, marker) != (1, *b"T")
            || msg
                .flags
                .intersects(ReturnFlags::TRUNC | ReturnFlags::CTRUNC)
        {
            return Err(Error::Child);
        }
        let mut messages = rights.drain();
        let Some(RecvAncillaryMessage::ScmRights(fds)) = messages.next() else {
            return Err(Error::Child);
        };
        let fds = fds
            .collect::<Vec<_>>()
            .try_into()
            .map_err(|_| Error::Child)?;
        if messages.next().is_some() {
            return Err(Error::Child);
        }
        Ok(Self(Mutex::new(Some(fds))))
    }

    pub(super) fn exchange(
        &self,
        frame: &[u8],
        stages: Vec<OwnedFd>,
        live: impl Fn() -> bool,
        pipe_limit: Option<Duration>,
        write_until: Option<Instant>,
    ) -> Result<Vec<u8>> {
        let [request, reply, _owner, status] = self.0.lock().unwrap().take().ok_or(Error::Child)?;
        let request = UnixStream::from(request);
        let reply = File::from(reply);
        let mut status = File::from(status);
        nonblock(&request)?;
        nonblock(&reply)?;
        nonblock(&status)?;
        // _owner closes on every exit. The fixture reports success only after
        // reaping unshare, and does not expose a process or provider handle.
        exchange_frames(
            RequestWriter::Socket(request),
            reply,
            frame,
            stages,
            live,
            pipe_limit,
            write_until,
            || {
                let mut byte = [0xff; 2];
                match status.read(&mut byte) {
                    Ok(n) => Ok(Some(n == 1 && byte[0] == 0)),
                    Err(e)
                        if matches!(
                            e.kind(),
                            io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                        ) =>
                    {
                        Ok(None)
                    }
                    Err(_) => Err(Error::Child),
                }
            },
        )
    }
}
