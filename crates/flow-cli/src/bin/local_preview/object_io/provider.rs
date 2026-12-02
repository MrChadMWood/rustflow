//! Internal shared-object stage bridge. No deployment or dispatch selector.

use super::{CONTENT_SEALS, FrozenPrefix, StagedObject};
use flow_model::{
    Error,
    artifact_ref::ArtifactRef,
    identity::BlobHasher,
    native_task::{Completion, Receipt},
    ordinary_object::ObjectFailure,
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use flow_runtime::{
    provider_read::{ProviderReadEndpoint, ProviderReadRoles},
    provider_upload::{ProviderUploadEndpoint, ProviderUploadIdentity, ProviderUploadOutcome},
};
use flow_store::artifact_verification::read_configured_s3_version_into;
use flow_store_postgres::{Error as PgError, PostgresTasks};
use rustix::fs;
use std::{
    fs::File,
    io::{self, Read},
    os::fd::AsFd,
    os::unix::fs::FileExt,
    path::Path,
    time::Instant,
};

const COPY_CHUNK: usize = 64 * 1024;

pub(in crate::runner) struct ProviderObjects {
    put: ProviderUploadEndpoint,
    get: ProviderReadEndpoint,
    workspace: String,
    bucket: String,
}

#[derive(Debug, PartialEq, Eq)]
pub(in crate::runner) enum UploadFailure {
    Prepare(ObjectFailure),
    NotSent,
    Rejected,
    /// A send was attempted. No completion, delete or repeat follows.
    OutcomeUnknown,
    /// A version was reported but cannot be represented by this binding.
    /// Not a pre-send failure; do not repeat the upload.
    InvalidAcknowledgedReference,
}

// No installed path provisions this binding or has the admission/transport
// contract to use it yet. These are private composition points, not a runner.
#[allow(dead_code, reason = "private bridge; shared dispatch is not activated")]
impl ProviderObjects {
    pub(in crate::runner) fn new(
        put: &Path,
        get: &Path,
        roles: ProviderReadRoles,
        workspace: &str,
        bucket: &str,
    ) -> Result<Self, Error> {
        let upload_roles = ProviderReadRoles { ..roles };
        Ok(Self {
            put: ProviderUploadEndpoint::new(put, upload_roles, workspace, bucket)?,
            get: ProviderReadEndpoint::new(get, roles, workspace, bucket)?,
            workspace: workspace.to_owned(),
            bucket: bucket.to_owned(),
        })
    }

    /// Send exactly one upload from the frozen ordinary return. The result is
    /// provisional; it grants neither input access nor native acceptance.
    pub(in crate::runner) fn upload_once(
        &self,
        prefix: FrozenPrefix,
        deadline: Instant,
    ) -> Result<ArtifactRef, UploadFailure> {
        let exact = ExactUpload::copy(prefix, deadline).map_err(UploadFailure::Prepare)?;
        let identity = ProviderUploadIdentity {
            workspace: &self.workspace,
            bucket: &self.bucket,
            blob_digest: &exact.digest,
            byte_count: exact.size,
        };
        let version = match self
            .put
            .upload_once(exact.file.as_fd(), &identity, deadline)
        {
            ProviderUploadOutcome::NotSent => return Err(UploadFailure::NotSent),
            ProviderUploadOutcome::Rejected => return Err(UploadFailure::Rejected),
            ProviderUploadOutcome::OutcomeUnknown => return Err(UploadFailure::OutcomeUnknown),
            ProviderUploadOutcome::ProvisionalVersion(version) => version,
        };
        ArtifactRef::s3(
            &self.workspace,
            &exact.digest,
            exact.size,
            &self.bucket,
            &version,
        )
        .map_err(|_| UploadFailure::InvalidAcknowledgedReference)
    }

    pub(super) fn copy_input(
        &self,
        reference: &ArtifactRef,
        sink: &File,
        limit: u64,
        deadline: Instant,
    ) -> Result<(), Error> {
        let reader = self.get.bind(reference)?;
        read_configured_s3_version_into(&reader, reference, limit, deadline, sink)?;
        Ok(())
    }

    /// Bind the artifact *from* the exact ordinary completion envelope. No
    /// provider I/O here: native SQL owns replay detection and runs the exact
    /// verifier only before a fresh fenced acceptance. No upload is possible
    /// on this path; do not turn a store error into permission to repeat.
    pub(in crate::runner) fn complete_return(
        &self,
        store: &mut PostgresTasks,
        completion: &Completion,
        bundle: &ResultBundle,
        limit: u64,
        deadline: Instant,
    ) -> Result<Receipt, PgError> {
        let ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Artifact(reference)),
            ..
        } = bundle.proposal()
        else {
            return Err(flow_model::native_task::Rejection::Invalid.into());
        };
        let reader = self.get.bind(reference).map_err(PgError::Artifact)?;
        store.complete_s3_bundle(completion, bundle, &reader, limit, deadline)
    }
}

struct ExactUpload {
    file: File,
    digest: String,
    size: u64,
}

impl ExactUpload {
    fn copy(prefix: FrozenPrefix, deadline: Instant) -> Result<Self, ObjectFailure> {
        let fail = ObjectFailure::OutputWrite;
        before(deadline)?;
        let StagedObject(file) = StagedObject::new().map_err(|_| fail)?;
        let mut buffer = [0; COPY_CHUNK];
        let mut hasher = BlobHasher::default();
        let size = prefix.size;
        let mut reader = prefix.reader();
        while reader.offset < size {
            before(deadline)?;
            let offset = reader.offset;
            let count = match reader.read(&mut buffer) {
                Ok(n) if n > 0 => n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                _ => return Err(fail),
            };
            let mut chunk = &buffer[..count];
            let mut at = offset;
            while !chunk.is_empty() {
                before(deadline)?;
                match file.write_at(chunk, at) {
                    Ok(n) if n > 0 => {
                        at += n as u64;
                        chunk = &chunk[n..];
                    }
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    _ => return Err(fail),
                }
            }
            hasher.update(&buffer[..count]).map_err(|_| fail)?;
        }
        drop(prefix); // caller no longer needs the larger worker inode
        before(deadline)?;
        fs::fcntl_add_seals(&file, CONTENT_SEALS).map_err(|_| fail)?;
        let (digest, copied) = hasher.finish();
        if copied != size || file.metadata().map_err(|_| fail)?.len() != size {
            return Err(fail);
        }
        before(deadline)?;
        Ok(Self { file, digest, size })
    }
}

fn before(deadline: Instant) -> Result<(), ObjectFailure> {
    if Instant::now() >= deadline {
        return Err(ObjectFailure::OutputWrite);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runner::object_io::InputResolver;
    use flow_model::identity::blob_digest;
    use rustix::io::{FdFlags, fcntl_getfd};
    use std::{
        env,
        io::{Seek, Write},
        os::unix::fs::MetadataExt,
        process::Command,
        time::Duration,
    };

    fn deadline() -> Instant {
        Instant::now() + Duration::from_secs(3)
    }

    #[test]
    fn exact_upload_copy_is_private_sealed_and_position_independent() {
        let cap = 2 * COPY_CHUNK + 31;
        let bytes = (0..cap).map(|i| (i % 251) as u8).collect::<Vec<_>>();
        for size in [0, COPY_CHUNK + 19, cap] {
            let stage = StagedObject::output(cap as u64).unwrap();
            let mut worker = File::from(stage.writer().unwrap());
            worker.write_all(&bytes).unwrap();
            assert_eq!(worker.stream_position().unwrap(), cap as u64);
            let frozen = stage.freeze(cap as u64, size as u64).unwrap();
            let mut exact = ExactUpload::copy(frozen, deadline()).unwrap();
            assert_eq!(worker.stream_position().unwrap(), cap as u64);
            assert_eq!(worker.metadata().unwrap().len(), cap as u64);
            assert!(worker.write_at(b"!", 0).is_err());
            let metadata = exact.file.metadata().unwrap();
            assert_ne!((metadata.dev(), metadata.ino()), {
                let meta = worker.metadata().unwrap();
                (meta.dev(), meta.ino())
            });
            assert_eq!(metadata.len(), size as u64);
            assert_eq!(metadata.nlink(), 0);
            assert_eq!(metadata.mode() & 0o777, 0o600);
            assert_eq!(exact.size, size as u64);
            assert_eq!(exact.digest, blob_digest(&bytes[..size]));
            assert_eq!(fs::fcntl_get_seals(&exact.file).unwrap(), CONTENT_SEALS);
            assert!(fcntl_getfd(&exact.file).unwrap().contains(FdFlags::CLOEXEC));
            assert_eq!(exact.file.stream_position().unwrap(), 0);
            let mut actual = Vec::new();
            exact.file.read_to_end(&mut actual).unwrap();
            assert_eq!(actual, bytes[..size]);
        }
    }

    #[test]
    fn expired_copy_cannot_prepare_even_an_empty_descriptor() {
        let prefix = StagedObject::output(8).unwrap().freeze(8, 0).unwrap();
        assert!(matches!(
            ExactUpload::copy(prefix, Instant::now()),
            Err(ObjectFailure::OutputWrite)
        ));
    }

    #[test]
    #[ignore = "requires Linux user/network namespaces and mapped subordinate roles"]
    fn stage_provider_roles() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let status = Command::new("unshare")
            .args(["--user", "--map-root-user", "--map-auto", "--net"])
            .arg(env::var_os("NATIVE_PROVIDER_FIXTURE_PYTHON").unwrap_or("python3".into()))
            .args(["-B", "-m", "tools.tests.native_provider_read_subprocess"])
            .arg(env::current_exe().unwrap())
            .arg("stage")
            .current_dir(root)
            .status()
            .unwrap();
        assert!(status.success());
    }

    #[test]
    #[ignore = "spawned only by stage_provider_roles under the mapped caller UID"]
    fn stage_native_caller() {
        const BUCKET: &str = "provider-read-fixture";
        const WORKSPACE: &str = "workspace:r128:abababababababababababababababab";
        let case = env::var("NATIVE_PROVIDER_FIXTURE_CASE").unwrap();
        let path = env::var_os("NATIVE_PROVIDER_FIXTURE_ENDPOINT").unwrap();
        let provider = ProviderObjects::new(
            Path::new(&path),
            Path::new(&path),
            ProviderReadRoles {
                provider_uid: 1,
                caller_uid: 2,
                task_uid: 3,
            },
            WORKSPACE,
            BUCKET,
        )
        .unwrap();
        let mut bytes = b"provider fixture\0".repeat(5000);
        let size = if case == "upload-stage-zero" {
            0
        } else {
            bytes.len()
        };
        if case != "upload-stage-cap" {
            bytes.extend_from_slice(b"discarded suffix");
        }
        let cap = bytes.len() as u64;
        let worker_stage = StagedObject::output(cap).unwrap();
        let mut worker = File::from(worker_stage.writer().unwrap());
        worker.write_all(&bytes).unwrap();
        let prefix = worker_stage.freeze(cap, size as u64).unwrap();
        let deadline = deadline();

        // Can neither consume the listener's one upload nor return a stage.
        let expired = StagedObject::output(8).unwrap().freeze(8, 0).unwrap();
        assert_eq!(
            provider.upload_once(expired, Instant::now()),
            Err(UploadFailure::Prepare(ObjectFailure::OutputWrite))
        );
        let result = provider.upload_once(prefix, deadline);
        match case.as_str() {
            "upload-stage-unknown" => assert_eq!(result, Err(UploadFailure::OutcomeUnknown)),
            "upload-stage-refused" => assert_eq!(result, Err(UploadFailure::Rejected)),
            "upload-stage-wrong-peer" => assert_eq!(result, Err(UploadFailure::NotSent)),
            _ => {
                let reference = result.unwrap();
                assert_eq!(
                    reference,
                    ArtifactRef::s3(
                        WORKSPACE,
                        &blob_digest(&bytes[..size]),
                        size as u64,
                        BUCKET,
                        "fixture+1/="
                    )
                    .unwrap()
                );
                let resolver = InputResolver::Provider(&provider);
                if size > 0 {
                    assert!(matches!(
                        StagedObject::input(resolver, &reference, size as u64 - 1, deadline),
                        Err(Error("RESOURCE_LIMIT"))
                    ));
                }
                let stage = StagedObject::input(resolver, &reference, cap, deadline);
                if case == "upload-stage-corrupt" {
                    assert!(matches!(stage, Err(Error("ARTIFACT_DIGEST_MISMATCH"))));
                } else {
                    let stage = stage.unwrap();
                    assert_eq!(fs::fcntl_get_seals(&stage.0).unwrap(), CONTENT_SEALS);
                    let mut a = File::from(stage.reader().unwrap());
                    let mut b = File::from(stage.reader().unwrap());
                    assert!(a.write_all(b"!").is_err());
                    let mut out = Vec::new();
                    a.read_to_end(&mut out).unwrap();
                    assert_eq!(out, bytes[..size]);
                    out.clear();
                    b.read_to_end(&mut out).unwrap();
                    assert_eq!(out, bytes[..size]);
                }
            }
        }
    }
}
