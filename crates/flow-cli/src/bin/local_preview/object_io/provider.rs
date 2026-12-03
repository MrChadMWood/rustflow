//! Internal shared-object stage bridge. No deployment or dispatch selector.

use super::{CONTENT_SEALS, FrozenPrefix, StagedObject};
use crate::runner::admission::provider_handoff::ProviderHandoff;
use crate::runner::admission::{Operation, ProviderExchange, ProviderPermit, Refusal};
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
    path::{Path, PathBuf},
    time::Instant,
};

const COPY_CHUNK: usize = 64 * 1024;

#[cfg(test)]
#[path = "provider/attempt_fenced_fixture.rs"]
mod attempt_fenced_fixture;

pub(in crate::runner) struct ProviderObjects {
    put: ProviderUploadEndpoint,
    get: ProviderReadEndpoint,
    put_path: PathBuf,
    get_path: PathBuf,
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
            put_path: put.to_owned(),
            get_path: get.to_owned(),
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
            .check_upload_ready(prefix.size)
            .map_err(UploadFailure::Admission)?;
        let exact = ExactUpload::copy(prefix, deadline).map_err(UploadFailure::Prepare)?;
        let identity = ProviderUploadIdentity {
            workspace: &self.workspace,
            bucket: &self.bucket,
            blob_digest: &exact.digest,
            byte_count: exact.size,
        };
        let exchange = permit
            .begin(exact.size, Operation::Put, &self.put_path, deadline)
            .map_err(UploadFailure::Admission)?;
        let result = match self
            .put
            .upload_once(exact.file.as_fd(), &identity, deadline)
        {
            ProviderUploadOutcome::NotSent => Err(UploadFailure::NotSent),
            ProviderUploadOutcome::Rejected => Err(UploadFailure::Rejected),
            ProviderUploadOutcome::OutcomeUnknown => Err(UploadFailure::OutcomeUnknown),
            ProviderUploadOutcome::ProvisionalVersion(version) => ArtifactRef::s3(
                &self.workspace,
                &exact.digest,
                exact.size,
                &self.bucket,
                &version,
            )
            .map_err(|_| UploadFailure::InvalidAcknowledgedReference),
        };
        // Transport has already closed its socket (including receive queue).
        drop(exact);
        let hold = matches!(
            result,
            Err(UploadFailure::OutcomeUnknown | UploadFailure::InvalidAcknowledgedReference)
        );
        exchange.finish(hold);
        result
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

    pub(in crate::runner) fn attach(
        &self,
        handoff: ProviderHandoff,
        permit: &mut ProviderPermit<'_>,
        before: Option<Instant>,
    ) -> Result<Instant, Refusal> {
        handoff.receive(permit, &self.get_path, &self.put_path, before)
    }

    pub(in crate::runner) fn verify_return(
        &self,
        permit: &ProviderPermit<'_>,
        reference: &ArtifactRef,
        limit: u64,
        deadline: Instant,
    ) -> Result<(), Error> {
        let reader = self.reader(permit, reference)?;
        flow_store::artifact_verification::verify_configured_s3_version(
            &reader, reference, limit, deadline,
        )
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
        let reader = self.acceptance_reader(permit, bundle)?;
        store.complete_s3_bundle(completion, bundle, &reader, limit, deadline)
    }

    pub(in crate::runner) fn acceptance_reader<'a>(
        &'a self,
        permit: &'a ProviderPermit<'a>,
        bundle: &'a ResultBundle,
    ) -> Result<impl S3VersionReader + 'a, PgError> {
        let ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Artifact(reference)),
            ..
        } = bundle.proposal()
        else {
            return Err(flow_model::native_task::Rejection::Invalid.into());
        };
        let mut reader = self.reader(permit, reference).map_err(PgError::Artifact)?;
        reader.require_cleanup = true;
        Ok(reader)
    }

    fn reader<'a>(
        &'a self,
        permit: &'a ProviderPermit<'a>,
        reference: &'a ArtifactRef,
    ) -> Result<AdmittedRead<'a, impl S3VersionReader + 'a>, Error> {
        Ok(AdmittedRead {
            inner: self.get.bind(reference)?,
            permit,
            bytes: reference.byte_count(),
            path: &self.get_path,
            require_cleanup: false,
        })
    }
}

/// Bind without spending the exchange reservation. Only actual GET (not SQL
/// exact replay or local validation refusal) can leave provider resources live.
struct AdmittedRead<'a, R> {
    inner: R,
    permit: &'a ProviderPermit<'a>,
    bytes: u64,
    path: &'a Path,
    require_cleanup: bool,
}

impl<'a, R: S3VersionReader> S3VersionReader for AdmittedRead<'a, R> {
    type Body = AdmittedBody<'a, R::Body>;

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
        let exchange = self
            .permit
            .begin(self.bytes, Operation::Get, self.path, deadline)
            .map_err(|_| S3VersionReadError::Unverified)?;
        match self.inner.get_version(key, version, limit, deadline) {
            Ok(read) => Ok(S3VersionRead {
                returned_version_id: read.returned_version_id,
                body: AdmittedBody {
                    open: Some((read.body, exchange)),
                    cleanup: self.require_cleanup.then_some(self.permit),
                },
            }),
            Err(error) => {
                exchange.finish(false);
                Err(error)
            }
        }
    }
}

struct AdmittedBody<'a, R> {
    open: Option<(R, ProviderExchange<'a>)>,
    cleanup: Option<&'a ProviderPermit<'a>>,
}

impl<R: Read> Read for AdmittedBody<'_, R> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let cleanup = self.cleanup;
        let check_cleanup = || {
            if let Some(permit) = cleanup {
                permit
                    .check_ready(0)
                    .map_err(|_| io::Error::other("provider cleanup unconfirmed"))?;
            }
            Ok(0)
        };
        let Some((body, _)) = self.open.as_mut() else {
            return check_cleanup();
        };
        let count = body.read(buffer)?;
        if count == 0 && !buffer.is_empty() && cleanup.is_some() {
            // The store's existing EOF probe must not report success until
            // this exchange has closed and the owner has confirmed cleanup.
            self.close();
            return check_cleanup();
        }
        Ok(count)
    }
}

impl<R> AdmittedBody<'_, R> {
    fn close(&mut self) {
        if let Some((body, exchange)) = self.open.take() {
            // The exact source FD still counts even after the remote exits.
            drop(body);
            exchange.finish(false);
        }
    }
}

impl<R> Drop for AdmittedBody<'_, R> {
    fn drop(&mut self) {
        self.close();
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
        admission_with_control(cap, tasks, 1, 1)
    }

    fn admission_with_control(
        cap: u64,
        tasks: u64,
        control_slots: u64,
        control_fds: u64,
    ) -> (LocalAdmission, Demand) {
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
            control_slots,
            control_fds,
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
        let permit = permit.unwrap();
        let inner = SyntheticRead(Cell::new(0));
        let reader = AdmittedRead {
            inner,
            permit: &permit,
            bytes: 3,
            path: Path::new("/unused"),
            require_cleanup: false,
        };
        assert_eq!(reader.workspace(), "synthetic"); // metadata-only bind/replay
        assert_eq!(permit.check_ready(3), Ok(()));
        let mut body = reader
            .get_version("key", "exact", 3, deadline())
            .unwrap()
            .body;
        let mut actual = Vec::new();
        body.read_to_end(&mut actual).unwrap();
        assert_eq!(actual, b"yes");
        assert_eq!(permit.check_ready(3), Err(Refusal::Unavailable));
        drop(body);
        assert!(matches!(
            reader.get_version("key", "exact", 3, deadline()),
            Err(S3VersionReadError::Unverified)
        ));
        assert_eq!(reader.inner.0.get(), 1);
        assert_eq!(permit.check_ready(3), Err(Refusal::Unavailable));
    }

    #[test]
    fn completion_reader_does_not_certify_exact_bytes_without_cleanup() {
        let (pool, demand) = admission(8, 1);
        let (_local, permit) = pool.try_attempt(&demand).unwrap();
        let permit = permit.unwrap();
        let exchange = permit
            .begin(3, Operation::Get, Path::new("/unused"), deadline())
            .unwrap();
        let reference = ArtifactRef::s3(
            "workspace:r128:abababababababababababababababab",
            &blob_digest(b"yes"),
            3,
            "provider-read-fixture",
            "exact",
        )
        .unwrap();
        let mut body = AdmittedBody {
            open: Some((b"yes".as_slice(), exchange)),
            cleanup: Some(&permit),
        };
        assert_eq!(
            flow_store::artifact_verification::verify_content(&reference, &mut body, 3, deadline()),
            Err(Error("ARTIFACT_IO"))
        );
        assert!(body.open.is_none()); // EOF closed the body, but no owner acknowledged it
        assert!(body.read(&mut [0]).is_err());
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
        role_fixture("stage");
    }

    #[test]
    #[ignore = "requires mapped Linux roles and offline Botocore fixture packages"]
    fn cleanup_provider_roles() {
        role_fixture("cleanup");
    }

    #[test]
    #[ignore = "requires mapped Linux roles and offline Botocore fixture packages"]
    fn handoff_provider_roles() {
        role_fixture("handoff");
    }

    fn role_fixture(mode: &str) {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let status = Command::new("unshare")
            .args(["--user", "--map-root-user", "--map-auto", "--net"])
            .arg(env::var_os("NATIVE_PROVIDER_FIXTURE_PYTHON").unwrap_or("python3".into()))
            .args(["-B", "-m", "tools.tests.native_provider_read_subprocess"])
            .arg(env::current_exe().unwrap())
            .arg(mode)
            .current_dir(root)
            .status()
            .unwrap();
        assert!(status.success());
    }

    #[test]
    #[ignore = "spawned only by cleanup_provider_roles under the mapped caller UID"]
    fn cleanup_native_caller() {
        use crate::runner::admission::CleanupOwner;
        use flow_store::artifact_verification::verify_configured_s3_version;
        use rustix::net::{self, AddressFamily, SocketAddrUnix, SocketFlags, SocketType};
        use std::os::unix::net::UnixStream;

        let fds = || -> std::collections::BTreeSet<_> {
            std::fs::read_dir("/proc/self/fd")
                .unwrap()
                .filter_map(|entry| {
                    let path = entry.ok()?.path();
                    let link = path.read_link().ok()?;
                    (!link.ends_with("fd")).then(|| (path.file_name().unwrap().to_owned(), link))
                })
                .collect()
        };

        const BUCKET: &str = "provider-read-fixture";
        const WORKSPACE: &str = "workspace:r128:abababababababababababababababab";
        let case = env::var("NATIVE_PROVIDER_FIXTURE_CASE").unwrap();
        let replacement = case.starts_with("replacement-");
        let workspace = if replacement || case.starts_with("cleanup-task-fenced") {
            flow_store::native_task::local_preview::NAMESPACE
        } else {
            WORKSPACE
        };
        let endpoint = if replacement {
            PathBuf::from("/proc/self/cwd/endpoint")
        } else {
            Path::new("/proc/self/cwd").join(&case).join("endpoint")
        };
        let put = endpoint.join("put");
        let get = endpoint.join("get");
        let provider = ProviderObjects::new(
            &put,
            &get,
            ProviderReadRoles {
                provider_uid: 1,
                caller_uid: 2,
                task_uid: 3,
            },
            workspace,
            BUCKET,
        )
        .unwrap();
        let deployed_task = case.starts_with("cleanup-task");
        let bytes = if deployed_task {
            br#"{"count":41}"#.to_vec()
        } else {
            b"provider fixture\0".repeat(5000)
        };
        let size = bytes.len() as u64;
        let cutoff = env::var("NATIVE_PROVIDER_FIXTURE_CUTOFF")
            .unwrap()
            .parse::<u64>()
            .unwrap();
        let baseline = fds();
        let handoff = env::var("NATIVE_PROVIDER_FIXTURE_RENDEZVOUS")
            .ok()
            .map(|address| {
                let stdin = std::fs::read_link("/proc/self/fd/0").unwrap();
                if case == "replacement-producer" {
                    assert!(stdin.to_str().unwrap().starts_with("socket:["));
                } else {
                    assert_eq!(stdin, Path::new("/dev/null"));
                }
                let rendezvous = net::socket_with(
                    AddressFamily::UNIX,
                    SocketType::SEQPACKET,
                    SocketFlags::CLOEXEC,
                    None,
                )
                .unwrap();
                net::connect(
                    &rendezvous,
                    &SocketAddrUnix::new_abstract_name(address.as_bytes()).unwrap(),
                )
                .unwrap();
                let peer = net::sockopt::socket_peercred(&rendezvous).unwrap();
                assert_eq!((peer.uid.as_raw(), peer.gid.as_raw()), (0, 0));
                ProviderHandoff {
                    rendezvous,
                    ticket: *b"role-handoff-001",
                    cutoff_ns: cutoff * 1_000_000_000,
                }
            });
        if replacement {
            let pg_fd = env::var("NATIVE_PROVIDER_FIXTURE_PG_FD").unwrap();
            assert_eq!(baseline.len(), 4, "unexpected worker startup FDs");
            for fd in ["0", "1", "2", pg_fd.as_str()] {
                assert!(baseline.iter().any(|(name, _)| name == fd));
            }
            let (pool, _) = admission_with_control(
                192_000,
                1,
                3,
                3 * crate::runner::lease::postgres::CONTROL_FDS,
            );
            super::attempt_fenced_fixture::replacement(&case, &provider, handoff.unwrap(), &pool);
            assert_eq!(fds(), baseline);
            return;
        }
        let reference = |version| {
            ArtifactRef::s3(workspace, &blob_digest(&bytes), size, BUCKET, version).unwrap()
        };
        if deployed_task || case == "cleanup-child-refused" {
            ordinary_child(&provider, handoff.unwrap(), reference("retained-v1"), &case);
            assert_eq!(fds(), baseline);
            return;
        }
        let (pool, demand) = admission(size, 1);
        let (local, permit) = pool.try_attempt(&demand).unwrap();
        let mut permit = permit.unwrap();
        let deadline = if let Some(handoff) = handoff {
            provider.attach(handoff, &mut permit, None).unwrap()
        } else {
            let control = UnixStream::from(io::stdin().as_fd().try_clone_to_owned().unwrap());
            let base = Instant::now();
            let now = rustix::time::clock_gettime(rustix::time::ClockId::Monotonic);
            let remaining = Duration::from_secs(cutoff)
                - Duration::new(
                    now.tv_sec.try_into().unwrap(),
                    now.tv_nsec.try_into().unwrap(),
                );
            let deadline = base + remaining;
            permit
                .attach_owner(CleanupOwner::new(control, &get, &put, deadline).unwrap())
                .unwrap();
            deadline
        };
        if case == "cleanup-sequential" {
            let input = reference("retained-v1");
            let sink = StagedObject::input(
                InputResolver::Provider(&provider, &permit),
                &input,
                size,
                deadline,
            )
            .unwrap();
            let mut data = Vec::new();
            File::from(sink.reader().unwrap())
                .read_to_end(&mut data)
                .unwrap();
            assert_eq!(data, bytes);
            assert_eq!(permit.check_ready(size), Ok(()));
        }
        let output = || {
            let stage = StagedObject::output(size).unwrap();
            File::from(stage.writer().unwrap())
                .write_all(&bytes)
                .unwrap();
            stage.freeze(size, size).unwrap()
        };
        let result = provider.upload_once(&permit, output(), deadline);
        if case == "cleanup-unknown" {
            assert_eq!(result, Err(UploadFailure::OutcomeUnknown));
            assert_eq!(permit.check_ready(size), Err(Refusal::Unavailable));
        } else {
            let uploaded = result.unwrap();
            assert_eq!(uploaded, reference("fixture+1/="));
            let reader = provider.reader(&permit, &uploaded).unwrap();
            let verified = verify_configured_s3_version(&reader, &uploaded, size, deadline);
            if case == "cleanup-sequential" {
                assert!(verified.is_ok());
                assert_eq!(permit.check_ready(size), Ok(()));
            } else {
                assert_eq!(verified, Err(Error("ARTIFACT_IO")));
            }
        }
        assert_eq!(
            provider.upload_once(&permit, output(), deadline),
            Err(UploadFailure::Admission(Refusal::Unavailable))
        );
        drop((local, permit));
        assert_eq!(fds(), baseline);
        if case == "cleanup-unconfirmed" {
            assert!(matches!(pool.try_attempt(&demand), Err(Refusal::Saturated)));
        } else {
            // Even unknown PUT can relinquish its *local* resources, without
            // changing its outcome or allowing this attempt to continue.
            assert!(pool.try_attempt(&demand).is_ok());
        }
    }

    fn ordinary_child(
        provider: &ProviderObjects,
        handoff: ProviderHandoff,
        input: ArtifactRef,
        case: &str,
    ) {
        use crate::runner::{Entry, Error as RunnerError, child, provider_attempt};
        use flow_model::native_task::{
            Admission, Deployment, Fence, Invocation, InvocationId, LossPolicy, PredecessorEvidence,
        };
        use flow_store::native_task::local_preview::RUN;
        use std::time::{SystemTime, UNIX_EPOCH};
        let cap = 96_000;
        let task: Task = serde_json::from_value(serde_json::json!({
            "name": "out", "inputs": {"value": "retained"},
            "output_codec": {"id": "json", "version": 1, "max_bytes": cap},
        }))
        .unwrap();
        let codec = task.output_codec.clone().unwrap();
        let objects = ObjectPlan {
            outputs: [
                (task.name.clone(), codec.clone()),
                ("retained".into(), codec),
            ]
            .into(),
        };
        let fenced = case.starts_with("cleanup-task-fenced");
        let revision = blob_digest(b"mapped ordinary exchange fixture");
        let invocation = Invocation {
            id: InvocationId {
                run: RUN.into(),
                revision: revision.clone(),
                task: task.name.clone(),
            },
            definition: revision,
            inputs: blob_digest(b"input"),
            output_contract: objects.digest(),
            loss_policy: LossPolicy::Hold,
        };
        let claim = Admission {
            fence: Fence {
                deployment: Deployment {
                    namespace: "fixture".into(),
                    incarnation: "incarnation".into(),
                },
                invocation: invocation.id.clone(),
                worker_incarnation: "worker".into(),
                attempt: "attempt".into(),
                epoch: 1,
            },
            invocation: invocation.clone(),
            lease_until_ms: (SystemTime::now().duration_since(UNIX_EPOCH).unwrap()
                + Duration::from_secs(30))
            .as_millis() as i64,
            predecessors: vec![PredecessorEvidence {
                task: "retained".into(),
                commit: "pinned".into(),
                outcome: blob_digest(b"pinned"),
            }],
        };
        let root = env::current_dir().unwrap().join(case);
        let abort = if case == "cleanup-task-aborted" {
            // Remain alive until the caller's fixed cutoff closes ownership.
            format!(
                "    with open({:?}, 'xb') as marker:\n        marker.write(b'started')\n    while True:\n        signal.pause()\n",
                root.join("task/started")
            )
        } else {
            String::new()
        };
        let source = format!(
            r#"from flow_sdk.local import task

@task(output_codec={{"id":"json", "version":1, "max_bytes":{cap}}})
def retained():
    raise AssertionError("retained predecessor must not run")

@task(inputs={{"value":"retained"}}, output_codec={{"id":"json", "version":1, "max_bytes":{cap}}})
def out(value):
    import builtins, os, signal
    assert builtins.fixture_task_startup_verified
    assert not os.access({endpoint:?}, os.X_OK)
    try:
        with open({credential:?}, "rb"):
            raise AssertionError("provider credential accessible")
    except PermissionError:
        pass
    assert value == {{"count": 41}}
{abort}    return {{"count": value["count"] + 1}}
"#,
            endpoint = root.join("endpoint"),
            credential = root.join("data/credential")
        );
        let entry = Entry {
            task: &task,
            source: &source,
            invocation,
            predecessors: vec!["retained".into()],
            retained: Default::default(),
            retained_objects: Default::default(),
        };
        let (pool, _) = admission(2 * cap, 1);
        if matches!(
            case,
            "cleanup-task-fenced-claim-lost" | "cleanup-task-fenced-claim-deadline"
        ) {
            // Keep the provider rendezvous live, but never spend its ticket or
            // enter the deployment's task launch exchange without a grant.
            super::attempt_fenced_fixture::lose_claim_commit(
                &pool,
                &entry,
                &objects,
                &input,
                &root.join("private"),
                case.ends_with("-deadline"),
            );
            drop(handoff);
            return;
        }
        let unshare =
            std::path::PathBuf::from(env::var_os("NATIVE_PROVIDER_FIXTURE_UNSHARE").unwrap());
        let bootstrap =
            std::path::PathBuf::from(env::var_os("NATIVE_PROVIDER_FIXTURE_BOOTSTRAP").unwrap());
        let trusted = child::TrustedLaunch::provision(&unshare, &bootstrap, 3, 3).unwrap();
        let deployed = env::var("NATIVE_PROVIDER_FIXTURE_TASK_ADDRESS")
            .ok()
            .map(|address| child::DeploymentExchange::receive(&address));
        let launch = if let Some(deployed) = &deployed {
            child::Launch::DeploymentFixture(deployed)
        } else {
            child::Launch::Trusted {
                provisioned: &trusted,
                task_python: Path::new("/usr/bin/false"),
            }
        };
        let demand = Demand::for_task(&task, &objects).unwrap();
        let payload = br#"{"count":42}"#;
        let expected = ArtifactRef::s3(
            input.workspace_id(),
            &blob_digest(payload),
            payload.len() as u64,
            input.s3_object().unwrap().bucket,
            "fixture+1/=",
        )
        .unwrap();
        if fenced {
            use super::attempt_fenced_fixture::FencedAttempt;

            assert!(matches!(launch, child::Launch::DeploymentFixture(_)));
            let (mut attempt, reserved) = FencedAttempt::claim(&pool, &entry, &objects, &input);
            let value = provider_attempt::stage(
                reserved,
                (
                    Default::default(),
                    [("retained", attempt.input.clone())].into(),
                ),
                (provider, handoff),
                launch,
            )
            .unwrap();
            let provider_attempt::Staged::Uploaded(upload) = value else {
                panic!("expected one provisional PUT from the ordinary task")
            };
            assert_eq!(upload.reference(), &expected);
            attempt.finish(&upload, case.ends_with("-stale"));
            drop(upload);
            assert!(pool.try_attempt(&demand).is_ok());
            return;
        }
        let attempt = provider_attempt::claim_with(&pool, &entry, &objects, |_| Ok(Some(claim)))
            .unwrap()
            .unwrap();
        let result = provider_attempt::prepare(
            attempt,
            (Default::default(), [("retained", input)].into()),
            (provider, handoff),
            launch,
        );
        if case == "cleanup-task" {
            match result.unwrap() {
                provider_attempt::Prepared::Provisional(reference) => {
                    assert_eq!(reference, expected)
                }
                _ => panic!("expected verified provisional output"),
            }
            assert!(pool.try_attempt(&demand).is_ok());
        } else {
            assert!(
                matches!(
                    (&result, case),
                    (
                        Err(provider_attempt::Failure::ChildOrAuthority(
                            RunnerError::LeaseLost
                        )),
                        "cleanup-task-aborted"
                    ) | (
                        Err(provider_attempt::Failure::ChildOrAuthority(
                            RunnerError::Child
                        )),
                        "cleanup-task-refused" | "cleanup-child-refused"
                    )
                ),
                "unexpected ordinary failure: {:?}",
                result.err()
            );
            assert!(matches!(pool.try_attempt(&demand), Err(Refusal::Saturated)));
        }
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
