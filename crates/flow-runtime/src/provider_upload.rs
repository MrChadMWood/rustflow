//! Trusted, unwired caller for the private Linux one-shot provider upload IPC.
use crate::provider_ipc::{
    Endpoint, MAX_VERSION, REPLY_HEADER, REQUEST_HEADER, Refused, before, check_descriptor,
    receive_packet, request_header,
};
use flow_model::Error;
use rustix::{
    fd::{BorrowedFd, OwnedFd},
    net::{self, SendAncillaryBuffer, SendAncillaryMessage, SendFlags},
};
use std::{io::IoSlice, mem::MaybeUninit, path::Path, time::Instant};

pub use crate::provider_ipc::ProviderRoles as ProviderUploadRoles;

/// Independently selected by trusted native code, not from task or provider metadata.
pub struct ProviderUploadIdentity<'a> {
    pub workspace: &'a str,
    pub bucket: &'a str,
    pub blob_digest: &'a str,
    pub byte_count: u64,
}

#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub enum ProviderUploadOutcome {
    /// No send syscall was attempted for this upload.
    NotSent,
    /// Authenticated, exact rejection before the provider callback.
    Rejected,
    /// A send was attempted; no usable acknowledgment established the outcome.
    OutcomeUnknown,
    /// The actual provider-reported version. Not read verification or acceptance.
    ProvisionalVersion(String),
}

/// One protected, deployment-owned absolute pathname and configured binding.
/// The provider behind it must already bind the same workspace, bucket,
/// endpoint and expected owner. No storage selector travels on the wire.
pub struct ProviderUploadEndpoint(Endpoint);

impl ProviderUploadEndpoint {
    pub fn new(
        path: &Path,
        roles: ProviderUploadRoles,
        workspace: &str,
        bucket: &str,
    ) -> Result<Self, Error> {
        Endpoint::new(path, roles, workspace, bucket)
            .map(Self)
            .map_err(|_| Error("INVALID_PROVIDER_UPLOAD_ENDPOINT"))
    }

    /// Borrow a private, readable, close-on-exec sealed file, with exact length.
    /// The provider verifies its digest before calling the backend. The caller
    /// retains ownership; the shared file offset is not used or changed here.
    /// Use the original absolute deadline. Never automatically retry a send.
    pub fn upload_once(
        &self,
        source: BorrowedFd<'_>,
        identity: &ProviderUploadIdentity<'_>,
        deadline: Instant,
    ) -> ProviderUploadOutcome {
        let Ok(packet) = self.prepare(source, identity, deadline) else {
            return ProviderUploadOutcome::NotSent;
        };
        let Ok(socket) = self.0.connect(deadline) else {
            return ProviderUploadOutcome::NotSent;
        };
        exchange(&socket, source, &packet, deadline)
    }

    fn prepare(
        &self,
        source: BorrowedFd<'_>,
        identity: &ProviderUploadIdentity<'_>,
        deadline: Instant,
    ) -> Result<[u8; REQUEST_HEADER], Refused> {
        before(deadline)?;
        if !self.0.matches(identity.workspace, identity.bucket) {
            return Err(Refused);
        }
        let packet = request_header(b"RFU1", identity.blob_digest, identity.byte_count)?;
        check_descriptor(source, identity.byte_count)?;
        Ok(packet)
    }
}

fn exchange(
    socket: &OwnedFd,
    source: BorrowedFd<'_>,
    packet: &[u8; REQUEST_HEADER],
    deadline: Instant,
) -> ProviderUploadOutcome {
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
    let mut ancillary = SendAncillaryBuffer::new(&mut space);
    let rights = [source];
    if !ancillary.push(SendAncillaryMessage::ScmRights(&rights)) || before(deadline).is_err() {
        return ProviderUploadOutcome::NotSent;
    }
    // Exactly one nonblocking sendmsg, even on EINTR/EAGAIN. Any failure from
    // this point on is uncertain unless the provider sends an exact reply.
    let sent = net::sendmsg(
        socket,
        &[IoSlice::new(packet)],
        &mut ancillary,
        SendFlags::NOSIGNAL,
    );
    if sent != Ok(packet.len()) {
        return ProviderUploadOutcome::OutcomeUnknown;
    }
    receive(socket, deadline)
}

fn receive(socket: &OwnedFd, deadline: Instant) -> ProviderUploadOutcome {
    use ProviderUploadOutcome::*;

    let mut packet = [0; REPLY_HEADER + MAX_VERSION];
    let Ok((reply, None)) = receive_packet(socket, &mut packet, deadline) else {
        return OutcomeUnknown;
    };
    let outcome = if reply == b"RFR1R" {
        Rejected
    } else if let Some(version) = reply
        .strip_prefix(b"RFR1S")
        .and_then(|version| std::str::from_utf8(version).ok())
        .filter(|version| {
            !version.is_empty()
                && *version != "null"
                && version
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_.~+/=".contains(&b))
        })
    {
        ProvisionalVersion(version.to_owned())
    } else {
        OutcomeUnknown
    };
    if before(deadline).is_err() {
        OutcomeUnknown
    } else {
        outcome
    }
}

#[cfg(test)]
mod tests;
