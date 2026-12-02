//! Internal shared-object stage bridge. No deployment or dispatch selector.

use super::{CONTENT_SEALS, FrozenPrefix, StagedObject};
use crate::runner::admission::{ProviderPermit, Refusal};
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
use flow_store::artifact_verification::{
    S3VersionRead, S3VersionReadError, S3VersionReader, read_configured_s3_version_into,
};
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
    Admission(Refusal),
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
        permit: &ProviderPermit<'_>,
        prefix: FrozenPrefix,
        deadline: Instant,
    ) -> Result<ArtifactRef, UploadFailure> {
        permit
            .check_ready(prefix.size)
            .map_err(UploadFailure::Admission)?;
        let exact = ExactUpload::copy(prefix, deadline).map_err(UploadFailure::Prepare)?;
        let identity = ProviderUploadIdentity {
            workspace: &self.workspace,
            bucket: &self.bucket,
            blob_digest: &exact.digest,
            byte_count: exact.size,
        };
        permit.begin(exact.size).map_err(UploadFailure::Admission)?;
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
        permit: &ProviderPermit<'_>,
        reference: &ArtifactRef,
        sink: &File,
        limit: u64,
        deadline: Instant,
    ) -> Result<(), Error> {
        let reader = self.reader(permit, reference)?;
        read_configured_s3_version_into(&reader, reference, limit, deadline, sink)?;
        Ok(())
    }

    /// Bind the artifact *from* the exact ordinary completion envelope. No
    /// provider I/O here: native SQL owns replay detection and runs the exact
    /// verifier only before a fresh fenced acceptance. No upload is possible
    /// on this path; do not turn a store error into permission to repeat.
    pub(in crate::runner) fn complete_return(
        &self,
        permit: &ProviderPermit<'_>,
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
        let reader = self.reader(permit, reference).map_err(PgError::Artifact)?;
        store.complete_s3_bundle(completion, bundle, &reader, limit, deadline)
    }

    fn reader<'a>(
        &'a self,
        permit: &'a ProviderPermit<'a>,
        reference: &'a ArtifactRef,
    ) -> Result<impl S3VersionReader + 'a, Error> {
        Ok(AdmittedRead {
            inner: self.get.bind(reference)?,
            permit,
            bytes: reference.byte_count(),
        })
    }
}

/// Bind without spending the exchange reservation. Only actual GET (not SQL
/// exact replay or local validation refusal) can leave provider resources live.
struct AdmittedRead<'a, R> {
    inner: R,
    permit: &'a ProviderPermit<'a>,
    bytes: u64,
}

impl<R: S3VersionReader> S3VersionReader for AdmittedRead<'_, R> {
    type Body = R::Body;

    fn workspace(&self) -> &str {
        self.inner.workspace()
    }

    fn bucket(&self) -> &str {
        self.inner.bucket()
    }

    fn get_version(
        &self,
        key: &str,
        version: &str,
        limit: u64,
        deadline: Instant,
    ) -> Result<S3VersionRead<Self::Body>, S3VersionReadError> {
        self.permit
            .begin(self.bytes)
            .map_err(|_| S3VersionReadError::Unverified)?;
        self.inner.get_version(key, version, limit, deadline)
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
    use crate::runner::{
        admission::{Demand, Limits, LocalAdmission},
        object_io::InputResolver,
        wire::Task,
    };
    use flow_model::{identity::blob_digest, ordinary_object::ObjectPlan};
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

    fn admission(cap: u64, tasks: u64) -> (LocalAdmission, Demand) {
        let task: Task = serde_json::from_value(serde_json::json!({
            "name": "out", "inputs": {},
            "output_codec": {"id": "json", "version": 1, "max_bytes": cap},
        }))
        .unwrap();
        let plan = ObjectPlan {
            outputs: [(task.name.clone(), task.output_codec.clone().unwrap())].into(),
        };
        let pool = LocalAdmission::new(Limits {
            tasks,
            stage_bytes: 2 * cap * tasks,
            fds: 64,
            providers: tasks,
            control_slots: 1,
            control_fds: 1,
            attempt_fds: 8,
            provider_fds: 8,
        })
        .unwrap();
        (pool, Demand::for_task(&task, &plan).unwrap())
    }

    #[test]
    fn provider_reader_holds_exchange_even_after_body_or_error_returns() {
        struct SyntheticRead(Cell<u8>);
        use std::cell::Cell;
        impl S3VersionReader for SyntheticRead {
            type Body = &'static [u8];

            fn workspace(&self) -> &str {
                "synthetic"
            }
            fn bucket(&self) -> &str {
                "synthetic"
            }
            fn get_version(
                &self,
                _: &str,
                _: &str,
                _: u64,
                _: Instant,
            ) -> Result<S3VersionRead<Self::Body>, S3VersionReadError> {
                let count = self.0.get();
                self.0.set(count + 1);
                if count == 0 {
                    Ok(S3VersionRead {
                        returned_version_id: Some("exact".into()),
                        body: b"yes",
                    })
                } else {
                    Err(S3VersionReadError::MissingVersion)
                }
            }
        }
        let (pool, demand) = admission(8, 1);
        let (_local, permit) = pool.try_attempt(&demand).unwrap();
        let mut permit = permit.unwrap();
        let inner = SyntheticRead(Cell::new(0));
        let reader = AdmittedRead {
            inner,
            permit: &permit,
            bytes: 3,
        };
        assert_eq!(reader.workspace(), "synthetic"); // metadata-only bind/replay
        assert_eq!(permit.check_ready(3), Ok(()));
        assert_eq!(
            reader
                .get_version("key", "exact", 3, deadline())
                .unwrap()
                .body,
            b"yes"
        );
        assert!(matches!(
            reader.get_version("key", "exact", 3, deadline()),
            Err(S3VersionReadError::Unverified)
        ));
        assert_eq!(reader.inner.0.get(), 1);
        // This test supplies independent terminal evidence, unlike a wire reply.
        let inner = reader.inner;
        permit.confirm_cleanup();
        let reader = AdmittedRead {
            inner,
            permit: &permit,
            bytes: 3,
        };
        assert!(matches!(
            reader.get_version("key", "exact", 3, deadline()),
            Err(S3VersionReadError::MissingVersion)
        ));
        assert_eq!(permit.check_ready(3), Err(Refusal::Unavailable));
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
    fn upload_preparation_and_transport_entry_have_different_cleanup_accounting() {
        // An impossible pathname: /dev/null is not a directory. No live
        // provider, namespace fixture, or credentials are needed.
        let endpoint = Path::new("/dev/null/provider.sock");
        let provider = ProviderObjects::new(
            endpoint,
            endpoint,
            ProviderReadRoles {
                provider_uid: 1,
                caller_uid: 2,
                task_uid: 3,
            },
            "workspace:r128:abababababababababababababababab",
            "provider-read-fixture",
        )
        .unwrap();
        let (pool, demand) = admission(8, 1);
        let (_local, permit) = pool.try_attempt(&demand).unwrap();
        let permit = permit.unwrap();
        let prefix = || StagedObject::output(8).unwrap().freeze(8, 0).unwrap();
        assert_eq!(
            provider.upload_once(&permit, prefix(), Instant::now()),
            Err(UploadFailure::Prepare(ObjectFailure::OutputWrite))
        );
        assert_eq!(permit.check_ready(0), Ok(()));
        assert_eq!(
            provider.upload_once(&permit, prefix(), deadline()),
            Err(UploadFailure::NotSent)
        );
        // The caller's NotSent classification does not identify whether a
        // connection reached a listener/started a bootstrap in the general case.
        assert_eq!(
            provider.upload_once(&permit, prefix(), deadline()),
            Err(UploadFailure::Admission(Refusal::Unavailable))
        );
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
        // This fixture has no cleanup acknowledgment to the caller. Reserve
        // separate capacity for its independent PUT and GET test exchanges.
        let (pool, demand) = admission(cap, 2);
        let (_local, put) = pool.try_attempt(&demand).unwrap();
        let put = put.unwrap();
        let worker_stage = StagedObject::output(cap).unwrap();
        let mut worker = File::from(worker_stage.writer().unwrap());
        worker.write_all(&bytes).unwrap();
        let prefix = worker_stage.freeze(cap, size as u64).unwrap();
        let deadline = deadline();

        // Can neither consume the listener's one upload nor return a stage.
        let expired = StagedObject::output(8).unwrap().freeze(8, 0).unwrap();
        assert_eq!(
            provider.upload_once(&put, expired, Instant::now()),
            Err(UploadFailure::Prepare(ObjectFailure::OutputWrite))
        );
        let result = provider.upload_once(&put, prefix, deadline);
        assert_eq!(put.check_ready(size as u64), Err(Refusal::Unavailable));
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
                let (_local_get, get) = pool.try_attempt(&demand).unwrap();
                let get = get.unwrap();
                let resolver = InputResolver::Provider(&provider, &get);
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
