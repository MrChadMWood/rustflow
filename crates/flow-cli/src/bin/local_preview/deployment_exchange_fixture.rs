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

use flow_model::native_task::{Deployment, InvocationId};

/// Evidence from the trusted launcher, not from the task or Python stdout.
#[derive(serde::Deserialize, serde::Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(in crate::runner) struct TaskLaunchBinding {
    pub(in crate::runner) plan_sha256: String,
    pub(in crate::runner) invocation: InvocationId,
    pub(in crate::runner) deployment: Deployment,
    pub(in crate::runner) worker: String,
    pub(in crate::runner) commit: String,
    pub(in crate::runner) cutoff_ns: u64,
    pub(in crate::runner) decoder_sha256: String,
}

pub(in crate::runner) struct DeploymentExchange {
    endpoints: Mutex<Option<[OwnedFd; 4]>>,
    approved_json_invocation: Option<InvocationId>,
}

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
        Self::receive_packet(endpoint, 0, 0, Duration::from_secs(3), None).unwrap()
    }

    pub(in crate::runner) fn receive_connected(
        endpoint: OwnedFd,
        uid: u32,
        gid: u32,
        budget: Duration,
        expected: &TaskLaunchBinding,
    ) -> Result<Self> {
        Self::receive_packet(endpoint, uid, gid, budget, Some(expected))
    }

    fn receive_packet(
        endpoint: OwnedFd,
        uid: u32,
        gid: u32,
        budget: Duration,
        expected: Option<&TaskLaunchBinding>,
    ) -> Result<Self> {
        let peer = sockopt::socket_peercred(&endpoint).map_err(|_| Error::Child)?;
        if (peer.uid.as_raw(), peer.gid.as_raw()) != (uid, gid) || budget.is_zero() {
            return Err(Error::Child);
        }
        sockopt::set_socket_timeout(&endpoint, sockopt::Timeout::Recv, Some(budget))
            .map_err(|_| Error::Child)?;
        let until = Instant::now().checked_add(budget).ok_or(Error::Child)?;
        let mut packet = [0; 2048];
        let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(4))];
        let mut rights = RecvAncillaryBuffer::new(&mut space);
        let msg = net::recvmsg(
            &endpoint,
            &mut [IoSliceMut::new(&mut packet)],
            &mut rights,
            RecvFlags::CMSG_CLOEXEC,
        )
        .map_err(|_| Error::Child)?;
        if Instant::now() >= until
            || msg
                .flags
                .intersects(ReturnFlags::TRUNC | ReturnFlags::CTRUNC)
        {
            return Err(Error::Child);
        }
        let bytes = &packet[..msg.bytes];
        let approved_json_invocation = match expected {
            Some(expected) => {
                // Only the wheel-checking operator launcher emits T2. T1
                // authenticated a measurement, not strict JSON v1 support.
                let binding = bytes.strip_prefix(b"T2").ok_or(Error::Child)?;
                let actual: TaskLaunchBinding =
                    serde_json::from_slice(binding).map_err(|_| Error::Child)?;
                if &actual != expected {
                    return Err(Error::Child);
                }
                Some(actual.invocation)
            }
            None if bytes == b"T" => None,
            None => return Err(Error::Child),
        };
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
        Ok(Self {
            endpoints: Mutex::new(Some(fds)),
            approved_json_invocation,
        })
    }

    pub(in crate::runner) fn approved_json_invocation(&self) -> Option<&InvocationId> {
        self.approved_json_invocation.as_ref()
    }

    pub(super) fn exchange(
        &self,
        frame: &[u8],
        stages: Vec<OwnedFd>,
        live: impl Fn() -> bool,
        pipe_limit: Option<Duration>,
        write_until: Option<Instant>,
    ) -> Result<Vec<u8>> {
        let [request, reply, _owner, status] =
            self.endpoints.lock().unwrap().take().ok_or(Error::Child)?;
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

#[cfg(test)]
mod tests {
    use super::*;
    use rustix::net::{SendAncillaryBuffer, SendAncillaryMessage, SendFlags, sendmsg, socketpair};
    use std::{io::IoSlice, os::fd::AsFd};

    fn binding() -> TaskLaunchBinding {
        TaskLaunchBinding {
            plan_sha256: "plan".into(),
            invocation: InvocationId {
                run: "r".into(),
                revision: "v".into(),
                task: "task".into(),
            },
            deployment: Deployment {
                namespace: "ns".into(),
                incarnation: "i".into(),
            },
            worker: "worker".into(),
            commit: "key".into(),
            cutoff_ns: 42,
            decoder_sha256: "actual-installed-decoder".into(),
        }
    }

    #[test]
    fn task_endpoints_require_exact_launcher_binding() {
        for change in [
            "none",
            "legacy",
            "measurement_only",
            "plan",
            "invocation",
            "deployment",
            "worker",
            "commit",
            "cutoff",
            "decoder",
        ] {
            let (tx, rx) = socketpair(
                AddressFamily::UNIX,
                SocketType::SEQPACKET,
                SocketFlags::CLOEXEC,
                None,
            )
            .unwrap();
            let mut actual = binding();
            match change {
                "plan" => actual.plan_sha256.push('x'),
                "invocation" => actual.invocation.task.push('x'),
                "deployment" => actual.deployment.incarnation.push('x'),
                "worker" => actual.worker.push('x'),
                "commit" => actual.commit.push('x'),
                "cutoff" => actual.cutoff_ns += 1,
                "decoder" => actual.decoder_sha256.push('x'),
                _ => (),
            }
            let mut packet = b"T".to_vec();
            if change != "legacy" {
                packet.push(if change == "measurement_only" {
                    b'1'
                } else {
                    b'2'
                });
                packet.extend(serde_json::to_vec(&actual).unwrap());
            }
            let (request, mut task) = UnixStream::pair().unwrap();
            let (reply, _reply_peer) = UnixStream::pair().unwrap();
            let (lifetime, _lifetime_peer) = UnixStream::pair().unwrap();
            let (status, _status_peer) = UnixStream::pair().unwrap();
            let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(4))];
            let mut ancillary = SendAncillaryBuffer::new(&mut space);
            let descriptors = [
                request.as_fd(),
                reply.as_fd(),
                lifetime.as_fd(),
                status.as_fd(),
            ];
            assert!(ancillary.push(SendAncillaryMessage::ScmRights(&descriptors)));
            sendmsg(
                &tx,
                &[IoSlice::new(&packet)],
                &mut ancillary,
                SendFlags::empty(),
            )
            .unwrap();
            drop(request);
            let endpoints = DeploymentExchange::receive_connected(
                rx,
                rustix::process::geteuid().as_raw(),
                rustix::process::getegid().as_raw(),
                Duration::from_secs(1),
                &binding(),
            );
            assert_eq!(endpoints.is_ok(), change == "none", "{change}");
            if let Ok(endpoints) = &endpoints {
                assert_eq!(
                    endpoints.approved_json_invocation(),
                    Some(&binding().invocation)
                );
            }
            drop(endpoints);
            task.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
            assert_eq!(
                task.read(&mut [0]).unwrap(),
                0,
                "no stage descriptor send on {change}"
            );
        }
    }
}
