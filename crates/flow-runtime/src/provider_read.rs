//! Trusted, unwired caller for the private Linux exact-version provider IPC.
use crate::provider_ipc::{
    Endpoint, MAX_BYTES, MAX_VERSION, REPLY_HEADER, REQUEST_HEADER, Refused, before,
    check_descriptor, receive_packet, request_header, socket_io,
};
use flow_model::{Error, artifact_ref::ArtifactRef};
use flow_store::artifact_verification::{S3VersionRead, S3VersionReadError, S3VersionReader};
use rustix::{
    event::PollFlags,
    fd::OwnedFd,
    net::{self, SendFlags},
};
use std::{
    fs::File,
    io::{self, Read},
    os::unix::fs::FileExt,
    path::Path,
    time::Instant,
};

pub use crate::provider_ipc::ProviderRoles as ProviderReadRoles;

const UNVERIFIED: S3VersionReadError = S3VersionReadError::Unverified;

impl From<Refused> for S3VersionReadError {
    fn from(_: Refused) -> Self {
        UNVERIFIED
    }
}

/// One deployment-owned pathname and its authenticated workspace/bucket binding.
/// The deployment must protect the pathname and enforce the role separation;
/// the provider behind it must bind the same workspace/bucket, endpoint and
/// expected owner. Neither this configuration nor the reference is a read grant.
pub struct ProviderReadEndpoint(Endpoint, #[cfg(test)] std::cell::RefCell<Option<OwnedFd>>);

impl ProviderReadEndpoint {
    pub fn new(
        path: &Path,
        roles: ProviderReadRoles,
        workspace: &str,
        bucket: &str,
    ) -> Result<Self, Error> {
        Endpoint::new(path, roles, workspace, bucket)
            .map(|endpoint| {
                Self(
                    endpoint,
                    #[cfg(test)]
                    std::cell::RefCell::new(None),
                )
            })
            .map_err(|_| Error("INVALID_PROVIDER_READ_ENDPOINT"))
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
        if !self.0.matches(reference.workspace_id(), object.bucket) {
            return Err(Error("ARTIFACT_STORAGE_MISMATCH"));
        }
        if reference.byte_count() > MAX_BYTES {
            return Err(Error("RESOURCE_LIMIT"));
        }
        Ok(BoundRead {
            endpoint: &self.0,
            #[cfg(test)]
            test_connection: &self.1,
            reference,
            key: object.key,
            version: object.version_id,
        })
    }
}

struct BoundRead<'a> {
    endpoint: &'a Endpoint,
    #[cfg(test)]
    test_connection: &'a std::cell::RefCell<Option<OwnedFd>>,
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

        // ArtifactRef already validates the exact version alphabet and length.
        let mut packet = [0; REQUEST_HEADER + MAX_VERSION];
        packet[..REQUEST_HEADER].copy_from_slice(&request_header(
            b"RFG1",
            self.reference.blob_digest(),
            count,
        )?);
        let packet = &mut packet[..REQUEST_HEADER + self.version.len()];
        packet[REQUEST_HEADER..].copy_from_slice(self.version.as_bytes());

        #[cfg(not(test))]
        let socket = self.endpoint.connect(deadline)?;
        #[cfg(test)]
        let socket = {
            before(deadline)?;
            // Only this test build can supply an already connected socket.
            // Framing, ancillary checks and verification still use common IPC.
            match self.test_connection.borrow_mut().take() {
                Some(socket) => socket,
                None => self.endpoint.connect(deadline)?,
            }
        };
        let sent = socket_io(&socket, PollFlags::OUT, deadline, || {
            net::send(&socket, packet, SendFlags::NOSIGNAL)
        })?;
        if sent != packet.len() {
            return Err(UNVERIFIED);
        }
        receive(&socket, self.version, count, deadline)
    }
}

fn receive(
    socket: &OwnedFd,
    version: &str,
    count: u64,
    deadline: Instant,
) -> Result<S3VersionRead<PositionalBody>, S3VersionReadError> {
    let mut packet = [0; REPLY_HEADER + MAX_VERSION];
    let (reply, descriptor) = receive_packet(socket, &mut packet, deadline)?;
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
