//! Exact-byte checks, intentionally separate from metadata acceptance and fetch authority.
use flow_model::{Error, artifact_ref::ArtifactRef, identity::BlobHasher};
use std::{io::Read, time::Instant};

/// Verify a full stream from its start through EOF. A successful check means
/// exact bytes were observed, not that the object was durable or reachable.
/// The deadline is checked around reads; transports must bound blocking I/O.
pub fn verify_content(
    reference: &ArtifactRef,
    mut body: impl Read,
    byte_limit: u64,
    deadline: Instant,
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
        hasher.update(buffer.get(..count).ok_or(Error("ARTIFACT_IO"))?)?;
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
    if Instant::now() >= deadline {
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
    verify_content(reference, body, byte_limit, deadline)
}
