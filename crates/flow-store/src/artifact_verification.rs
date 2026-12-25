//! Exact-byte checks, intentionally separate from metadata acceptance and fetch authority.
pub mod named_returns;

use flow_model::{
    Error, artifact_ref::ArtifactRef, identity::BlobHasher,
    native_selection::PendingCaptureSelection,
};
use std::{
    io::{self, Read, Write},
    time::Instant,
};

/// Verify a full stream from its start through EOF. A successful check means
/// exact bytes were observed, not that the object was durable or reachable.
/// The deadline is checked around reads; transports must bound blocking I/O.
pub fn verify_content(
    reference: &ArtifactRef,
    body: impl Read,
    byte_limit: u64,
    deadline: Instant,
) -> Result<(), Error> {
    verify_stream(reference, body, byte_limit, deadline, |_| Ok(()))
}

pub(crate) fn verify_stream(
    reference: &ArtifactRef,
    mut body: impl Read,
    byte_limit: u64,
    deadline: Instant,
    mut capture: impl FnMut(&[u8]) -> Result<(), Error>,
) -> Result<(), Error> {
    let mut remaining = reference.byte_count();
    if remaining > byte_limit {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let mut buffer = [0; 64 * 1024];
    let mut hasher = BlobHasher::default();
    loop {
        check_deadline(deadline)?;
        // Read at most one byte beyond the declaration, including for empty
        // objects. Never drain an oversized response just to report failure.
        let cap = remaining.saturating_add(1).min(buffer.len() as u64) as usize;
        let read = body.read(&mut buffer[..cap]);
        check_deadline(deadline)?;
        let count = read.map_err(|_| Error("ARTIFACT_IO"))?;
        if count == 0 {
            break;
        }
        remaining = remaining
            .checked_sub(count as u64)
            .ok_or(Error("ARTIFACT_LENGTH_MISMATCH"))?;
        let chunk = buffer.get(..count).ok_or(Error("ARTIFACT_IO"))?;
        hasher.update(chunk)?;
        capture(chunk)?;
    }
    if remaining != 0 {
        return Err(Error("ARTIFACT_LENGTH_MISMATCH"));
    }
    if hasher.finish().0 != reference.blob_digest() {
        return Err(Error("ARTIFACT_DIGEST_MISMATCH"));
    }
    Ok(())
}

fn check_deadline(deadline: Instant) -> Result<(), Error> {
    if crate::deadline_clock::now() >= deadline {
        return Err(Error("ARTIFACT_DEADLINE"));
    }
    Ok(())
}

/// Selected request coordinates and provider-returned version from a trusted
/// adapter. Caller-supplied headers or an echo of the expected version are not evidence.
pub struct S3ReadIdentity<'a> {
    pub bucket: &'a str,
    pub key: &'a str,
    pub requested_version_id: Option<&'a str>,
    pub returned_version_id: Option<&'a str>,
}

/// Response from a trusted deployment-configured transport, not from a worker
/// completion payload. The version must come from the provider response.
pub struct S3VersionRead<R> {
    pub returned_version_id: Option<String>,
    pub body: R,
}

/// Only authenticated evidence that the requested exact version is absent
/// qualifies as missing. Denied, ambiguous, or failed reads are unverified.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum S3VersionReadError {
    MissingVersion,
    Unverified,
}

/// Trusted read port bound to one deployment workspace, storage endpoint,
/// partition and expected bucket owner. Implementations must enforce those
/// bindings, select the exact version with no fallback, bound blocking I/O,
/// and use a versioned namespace protected from deletion and collection.
pub trait S3VersionReader {
    type Body: Read;

    fn workspace(&self) -> &str;
    fn bucket(&self) -> &str;
    /// `byte_limit` excludes the one-byte EOF probe used by the verifier.
    fn get_version(
        &self,
        key: &str,
        version: &str,
        byte_limit: u64,
        deadline: Instant,
    ) -> Result<S3VersionRead<Self::Body>, S3VersionReadError>;
}

/// Check a version produced by a completed durable upload. This verifies
/// identity and availability now, not retention or future worker access.
pub fn verify_configured_s3_version(
    reader: &impl S3VersionReader,
    reference: &ArtifactRef,
    byte_limit: u64,
    deadline: Instant,
) -> Result<(), Error> {
    match observe_configured_s3_version(reader, reference, byte_limit, deadline)? {
        true => Ok(()),
        false => Err(Error("ARTIFACT_UNAVAILABLE")),
    }
}

/// Fetch and return the verified body of a single exact-version GET. Never
/// reopen the object after verification or return its bytes on a failed check.
/// The limit bounds payload bytes; allow one additional byte for the EOF probe.
pub fn read_configured_s3_version(
    reader: &impl S3VersionReader,
    reference: &ArtifactRef,
    byte_limit: u64,
    deadline: Instant,
) -> Result<Vec<u8>, Error> {
    let body = configured_s3_body(reader, reference, byte_limit, deadline)?
        .ok_or(Error("ARTIFACT_UNAVAILABLE"))?;
    let size = usize::try_from(reference.byte_count()).map_err(|_| Error("RESOURCE_LIMIT"))?;
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(size)
        .map_err(|_| Error("RESOURCE_LIMIT"))?;
    verify_stream(reference, body, byte_limit, deadline, |chunk| {
        bytes.extend_from_slice(chunk);
        Ok(())
    })?;
    Ok(bytes)
}

/// Stream one exact-version GET into an owned, disposable private sink. Uses a
/// fixed buffer; the payload limit excludes the one-byte EOF probe.
///
/// Only trusted staging code may supply the reader, reference, and sink. Pass
/// a fresh, exclusively owned sink that preserves bytes as written and is
/// inaccessible to tasks and consumers.
/// The sink can contain unverified bytes during this call. It is returned only
/// after full verification and flush; on any error, discard the entire stage
/// (including any backing file). Success does not seal, sync, publish or accept
/// an input. Both the transport and sink must bound their blocking operations;
/// the deadline is checked around I/O, not enforced by interrupting it.
pub fn read_configured_s3_version_into<W: Write>(
    reader: &impl S3VersionReader,
    reference: &ArtifactRef,
    byte_limit: u64,
    deadline: Instant,
    mut private_sink: W,
) -> Result<W, Error> {
    let body = configured_s3_body(reader, reference, byte_limit, deadline)?
        .ok_or(Error("ARTIFACT_UNAVAILABLE"))?;
    verify_stream(reference, body, byte_limit, deadline, |chunk| {
        write_private_chunk(&mut private_sink, chunk, deadline)
    })?;
    check_deadline(deadline)?;
    let flushed = private_sink.flush();
    check_deadline(deadline)?;
    flushed.map_err(|_| Error("ARTIFACT_IO"))?;
    Ok(private_sink)
}

fn write_private_chunk(
    sink: &mut impl Write,
    mut chunk: &[u8],
    deadline: Instant,
) -> Result<(), Error> {
    while !chunk.is_empty() {
        check_deadline(deadline)?;
        let written = sink.write(chunk);
        check_deadline(deadline)?;
        match written {
            Ok(0) => return Err(Error("ARTIFACT_IO")),
            Ok(count) => chunk = chunk.get(count..).ok_or(Error("ARTIFACT_IO"))?,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => return Err(Error("ARTIFACT_IO")),
        }
    }
    Ok(())
}

/// Observe an exact version at the configured endpoint, without retention claims.
pub fn observe_configured_s3_version(
    reader: &impl S3VersionReader,
    reference: &ArtifactRef,
    byte_limit: u64,
    deadline: Instant,
) -> Result<bool, Error> {
    let Some(body) = configured_s3_body(reader, reference, byte_limit, deadline)? else {
        return Ok(false);
    };
    verify_content(reference, body, byte_limit, deadline)?;
    Ok(true)
}

fn configured_s3_body<R: S3VersionReader>(
    reader: &R,
    reference: &ArtifactRef,
    byte_limit: u64,
    deadline: Instant,
) -> Result<Option<R::Body>, Error> {
    let expected = reference
        .s3_object()
        .ok_or(Error("ARTIFACT_BACKEND_MISMATCH"))?;
    if reference.workspace_id() != reader.workspace() || expected.bucket != reader.bucket() {
        return Err(Error("ARTIFACT_STORAGE_MISMATCH"));
    }
    if reference.byte_count() > byte_limit {
        return Err(Error("RESOURCE_LIMIT"));
    }
    check_deadline(deadline)?;
    let response = reader.get_version(&expected.key, expected.version_id, byte_limit, deadline);
    check_deadline(deadline)?;
    let response = match response {
        Ok(read) => read,
        Err(S3VersionReadError::MissingVersion) => return Ok(None),
        Err(S3VersionReadError::Unverified) => return Err(Error("ARTIFACT_IO")),
    };
    check_s3_identity(
        reference,
        S3ReadIdentity {
            bucket: reader.bucket(),
            key: &expected.key,
            requested_version_id: Some(expected.version_id),
            returned_version_id: response.returned_version_id.as_deref(),
        },
    )?;
    Ok(Some(response.body))
}

/// A point observation, not an expiry or retention decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InputAvailability {
    Verified,
    Missing,
    Unverified,
}

#[derive(Debug, PartialEq, Eq)]
pub struct PendingInputAvailability {
    pub selection: PendingCaptureSelection,
    pub observations: Vec<(String, InputAvailability)>,
}

/// Check only selected pending inputs, with one EOF probe per input in the budget.
pub fn inspect_pending_inputs(
    selection: PendingCaptureSelection,
    byte_limit: u64,
    deadline: Instant,
    mut observe: impl FnMut(&ArtifactRef) -> Result<bool, Error>,
) -> Result<PendingInputAvailability, Error> {
    let inputs = || {
        selection
            .batches()
            .iter()
            .flat_map(|batch| &batch.batch.materializations)
    };
    let mut budget = byte_limit;
    for input in inputs() {
        budget = budget
            .checked_sub(input.artifact.byte_count())
            .and_then(|left| left.checked_sub(1))
            .ok_or(Error("RESOURCE_LIMIT"))?;
    }
    let mut observations = Vec::new();
    for input in inputs() {
        check_deadline(deadline)?;
        let result = observe(&input.artifact);
        check_deadline(deadline)?;
        let availability = match result {
            Ok(true) => InputAvailability::Verified,
            Ok(false) => InputAvailability::Missing,
            Err(error @ Error("ARTIFACT_DEADLINE")) => return Err(error),
            Err(_) => InputAvailability::Unverified,
        };
        observations.push((input.id.clone(), availability));
    }
    Ok(PendingInputAvailability {
        selection,
        observations,
    })
}

/// An S3 adapter must select the explicit version on the configured workspace's
/// bucket/account, then verify the response version and full body. This helper
/// does not perform network I/O, check permissions, or prove retention.
pub fn verify_s3_read(
    reference: &ArtifactRef,
    selection: S3ReadIdentity<'_>,
    body: impl Read,
    byte_limit: u64,
    deadline: Instant,
) -> Result<(), Error> {
    check_s3_identity(reference, selection)?;
    verify_content(reference, body, byte_limit, deadline)
}

fn check_s3_identity(reference: &ArtifactRef, selection: S3ReadIdentity<'_>) -> Result<(), Error> {
    let expected = reference
        .s3_object()
        .ok_or(Error("ARTIFACT_BACKEND_MISMATCH"))?;
    if expected.bucket != selection.bucket
        || expected.key != selection.key
        || Some(expected.version_id) != selection.requested_version_id
        || Some(expected.version_id) != selection.returned_version_id
    {
        return Err(Error("ARTIFACT_OBJECT_MISMATCH"));
    }
    Ok(())
}
