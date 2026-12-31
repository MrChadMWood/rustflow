//! Attempt-owned anonymous stages, never durable storage inodes. Native
//! acceptance is separate from preparing or uploading bytes.

use super::{Error, Result, admission::ProviderPermit};
use flow_model::{artifact_ref::ArtifactRef, ordinary_object::ObjectFailure};
use flow_store::native_artifacts::LocalArtifacts;
use rustix::fs::{self, MemfdFlags, Mode, OFlags, SealFlags};
use std::{
    fs::File,
    io::{self, Read},
    os::{
        fd::{AsRawFd, OwnedFd},
        unix::fs::FileExt,
    },
    time::Instant,
};

const EXTENT_SEALS: SealFlags = SealFlags::GROW.union(SealFlags::SHRINK);
const CONTENT_SEALS: SealFlags = SealFlags::WRITE.union(EXTENT_SEALS).union(SealFlags::SEAL);

#[path = "object_io/provider.rs"]
pub(super) mod provider;
#[path = "object_io/s3.rs"]
pub(super) mod s3;

/// Owner of the runner's managed-object storage for one command.
pub(super) enum OwnedObjectStore {
    Local(LocalArtifacts),
    S3(s3::S3Store),
}

impl OwnedObjectStore {
    pub(super) fn view(&self) -> ObjectStore<'_> {
        match self {
            Self::Local(cas) => ObjectStore::Local(cas),
            Self::S3(store) => ObjectStore::S3(store),
        }
    }
}

/// Where this runner keeps accepted managed-object bytes: a private local
/// CAS or a configured versioned S3-compatible bucket.
#[derive(Clone, Copy)]
pub(super) enum ObjectStore<'a> {
    Local(&'a LocalArtifacts),
    S3(&'a s3::S3Store),
}

impl<'a> From<&'a LocalArtifacts> for ObjectStore<'a> {
    fn from(cas: &'a LocalArtifacts) -> Self {
        Self::Local(cas)
    }
}

impl<'a> ObjectStore<'a> {
    pub(super) fn local(self) -> Option<&'a LocalArtifacts> {
        match self {
            Self::Local(cas) => Some(cas),
            Self::S3(_) => None,
        }
    }

    pub(super) fn storage(self) -> flow_store_postgres::ManagedObjectStorage {
        match self {
            Self::Local(_) => flow_store_postgres::ManagedObjectStorage::LocalCas,
            Self::S3(_) => flow_store_postgres::ManagedObjectStorage::VersionedS3,
        }
    }

    pub(super) fn resolver(self) -> InputResolver<'a> {
        match self {
            Self::Local(cas) => InputResolver::Local(cas),
            Self::S3(store) => InputResolver::S3(store),
        }
    }

    /// Read one accepted reference through EOF and check its exact identity,
    /// length and digest. For S3 this selects the pinned version only.
    pub(super) fn verify(
        self,
        reference: &ArtifactRef,
        limit: u64,
        deadline: Instant,
    ) -> std::result::Result<(), flow_model::Error> {
        match self {
            Self::Local(cas) => cas.copy_verified(reference, io::sink(), limit, deadline),
            Self::S3(store) => {
                let reader = store.reader();
                flow_store::artifact_verification::verify_configured_s3_version(
                    &reader, reference, limit, deadline,
                )
                .map_err(|error| flow_model::Error(reader.diagnose(error)))
            }
        }
    }

    /// Acceptance check outside SQL: the local CAS also requires a durable
    /// read-only blob; S3 requires the exact pinned version.
    pub(super) fn verify_durable(
        self,
        reference: &ArtifactRef,
        limit: u64,
        deadline: Instant,
    ) -> std::result::Result<(), flow_model::Error> {
        match self {
            Self::Local(cas) => cas.verify_durable(reference, limit, deadline),
            Self::S3(_) => self.verify(reference, limit, deadline),
        }
    }
}

/// Report a precise object-store diagnosis without bytes, keys or credentials.
pub(super) fn report_store_refusal(operation: &str, code: &str) {
    eprintln!("rflow: object store {operation} refused: {code}");
}

#[derive(Clone, Copy)]
pub(super) enum InputResolver<'a> {
    Local(&'a LocalArtifacts),
    S3(&'a s3::S3Store),
    // There is no trusted deployment selector in this cut.
    #[allow(dead_code, reason = "private bridge; shared dispatch is not activated")]
    Provider(&'a provider::ProviderObjects, &'a ProviderPermit<'a>),
}

pub(super) struct StagedObject(File);

impl StagedObject {
    fn new() -> Result<Self> {
        let file = fs::memfd_create(
            "rustflow-ordinary-object",
            MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING,
        )
        .map_err(|_| Error::Artifact)?;
        fs::fchmod(&file, Mode::from_raw_mode(0o600)).map_err(|_| Error::Artifact)?;
        Ok(Self(file.into()))
    }

    pub(super) fn output(limit: u64) -> Result<Self> {
        let stage = Self::new()?;
        stage.0.set_len(limit).map_err(|_| Error::Artifact)?;
        fs::fcntl_add_seals(&stage.0, EXTENT_SEALS).map_err(|_| Error::Artifact)?;
        Ok(stage)
    }

    pub(super) fn input(
        resolver: InputResolver<'_>,
        reference: &ArtifactRef,
        limit: u64,
        deadline: Instant,
    ) -> std::result::Result<Self, flow_model::Error> {
        let stage = Self::new().map_err(|_| flow_model::Error("ARTIFACT_IO"))?;
        match resolver {
            InputResolver::Local(cas) => cas.copy_verified(reference, &stage.0, limit, deadline)?,
            InputResolver::S3(store) => {
                let reader = store.reader();
                if let Err(error) =
                    flow_store::artifact_verification::read_configured_s3_version_into(
                        &reader, reference, limit, deadline, &stage.0,
                    )
                {
                    let code = reader.diagnose(error);
                    report_store_refusal("input read", code);
                    return Err(flow_model::Error(code));
                }
            }
            InputResolver::Provider(provider, permit) => {
                provider.copy_input(permit, reference, &stage.0, limit, deadline)?;
            }
        }
        fs::fcntl_add_seals(&stage.0, CONTENT_SEALS)
            .map_err(|_| flow_model::Error("ARTIFACT_IO"))?;
        if Instant::now() >= deadline {
            return Err(flow_model::Error("ARTIFACT_DEADLINE"));
        }
        Ok(stage)
    }

    /// Stage trusted retained bytes as one read-only attempt input.
    pub(super) fn sealed_bytes(bytes: &[u8]) -> Result<OwnedFd> {
        let stage = Self::new()?;
        stage
            .0
            .write_all_at(bytes, 0)
            .map_err(|_| Error::Artifact)?;
        fs::fcntl_add_seals(&stage.0, CONTENT_SEALS).map_err(|_| Error::Artifact)?;
        stage.reader()
    }

    /// Reopen only in the runner, to downgrade access and give each binding
    /// an independent cursor (dup or another rights message would share it).
    pub(super) fn reader(&self) -> Result<OwnedFd> {
        fs::open(
            format!("/proc/self/fd/{}", self.0.as_raw_fd()),
            OFlags::RDONLY | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map_err(|_| Error::Artifact)
    }

    pub(super) fn writer(&self) -> Result<OwnedFd> {
        rustix::io::fcntl_dupfd_cloexec(&self.0, 0).map_err(|_| Error::Artifact)
    }

    pub(super) fn freeze(
        self,
        limit: u64,
        size: u64,
    ) -> std::result::Result<FrozenPrefix, ObjectFailure> {
        if size > limit {
            return Err(ObjectFailure::SizeLimit);
        }
        // Freeze the inode before measuring or reading it, including against
        // descriptors the worker (or a descendant) might still have open.
        fs::fcntl_add_seals(&self.0, CONTENT_SEALS).map_err(|_| ObjectFailure::OutputWrite)?;
        if fs::fcntl_get_seals(&self.0).map_err(|_| ObjectFailure::OutputWrite)? != CONTENT_SEALS
            || self
                .0
                .metadata()
                .map_err(|_| ObjectFailure::OutputWrite)?
                .len()
                != limit
        {
            return Err(ObjectFailure::OutputWrite);
        }
        Ok(FrozenPrefix { file: self.0, size })
    }
}

/// The only readable representation of a task output: a logical prefix of
/// an irreversible, fixed-capacity inode. Reads never use the worker cursor.
pub(super) struct FrozenPrefix {
    file: File,
    size: u64,
}

impl FrozenPrefix {
    fn reader(&self) -> PrefixReader<'_> {
        PrefixReader {
            prefix: self,
            offset: 0,
        }
    }

    pub(super) fn install(
        self,
        cas: &LocalArtifacts,
        deadline: Instant,
    ) -> std::result::Result<ArtifactRef, ObjectFailure> {
        cas.install(self.reader(), self.size, deadline)
            .map_err(|_| ObjectFailure::OutputWrite)
    }

    /// Store the frozen output in the configured store and return its exact
    /// reference. For S3 the digest is computed first and signed as the
    /// payload hash; the reference pins the version the provider returned.
    /// A failed or unconfirmed upload is an output-write failure; nothing is
    /// accepted and the upload is not repeated.
    pub(super) fn store(
        self,
        store: ObjectStore<'_>,
        deadline: Instant,
    ) -> std::result::Result<ArtifactRef, ObjectFailure> {
        match store {
            ObjectStore::Local(cas) => self.install(cas, deadline),
            ObjectStore::S3(s3) => {
                let mut hasher = flow_model::identity::BlobHasher::default();
                let mut reader = self.reader();
                let mut buffer = vec![0; 64 * 1024];
                loop {
                    let count = reader
                        .read(&mut buffer)
                        .map_err(|_| ObjectFailure::OutputWrite)?;
                    if count == 0 {
                        break;
                    }
                    hasher
                        .update(&buffer[..count])
                        .map_err(|_| ObjectFailure::OutputWrite)?;
                }
                let (digest, size) = hasher.finish();
                if size != self.size || Instant::now() >= deadline {
                    return Err(ObjectFailure::OutputWrite);
                }
                s3.put(&digest, size, self.reader(), deadline)
                    .inspect_err(|code| report_store_refusal("upload", code))
                    .map_err(|_| ObjectFailure::OutputWrite)
            }
        }
    }
}

struct PrefixReader<'a> {
    prefix: &'a FrozenPrefix,
    offset: u64,
}

impl Read for PrefixReader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let want = (self.prefix.size - self.offset).min(buf.len() as u64) as usize;
        if want == 0 {
            return Ok(0);
        }
        let count = self.prefix.file.read_at(&mut buf[..want], self.offset)?;
        if count == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        self.offset += count as u64;
        Ok(count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        fs::{DirBuilder, Permissions},
        io::{self, BufRead, BufReader, Seek, Write},
        os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt},
        path::PathBuf,
        process::{Command, Stdio},
        sync::atomic::{AtomicUsize, Ordering},
    };

    const WS: &str = "workspace:r128:0123456789abcdef0123456789abcdef";

    struct Scratch(PathBuf);

    impl Scratch {
        fn new() -> Self {
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let root = std::env::temp_dir().canonicalize().unwrap();
            loop {
                let seq = NEXT.fetch_add(1, Ordering::Relaxed);
                let path = root.join(format!("rustflow-object-{}-{seq}", std::process::id()));
                match DirBuilder::new().mode(0o700).create(&path) {
                    Ok(()) => return Self(path),
                    Err(err) if err.kind() == io::ErrorKind::AlreadyExists => continue,
                    Err(err) => panic!("could not create object test root: {err}"),
                }
            }
        }

        fn cas(&self) -> LocalArtifacts {
            LocalArtifacts::initialize(&self.0, WS).unwrap()
        }

        fn blob(&self, reference: &ArtifactRef) -> PathBuf {
            self.0.join(WS).join(reference.local_blob_name().unwrap())
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// These oracles are bytes, limits and identity, not elapsed time; the
    /// expiry case passes an instant already reached.
    fn deadline() -> Instant {
        flow_store::native_artifacts::unbounded_deadline()
    }

    #[test]
    fn retained_json_stage_checks_native_outcome_before_child_exchange() {
        use crate::runner::{
            Graph, StagedReply,
            provider_attempt::verify_retained_json,
            stage_and_exchange,
            wire::{AttemptReply, Plan},
        };
        use flow_model::{
            native_task::{Admission, Deployment, Fence, PredecessorEvidence},
            result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
        };
        use std::cell::Cell;

        let raw = br#"{"version":1,"source":"...","artifacts":true,"tasks":[
            {"name":"producer","inputs":{},"output_codec":{"id":"json","version":1,"max_bytes":8}},
            {"name":"consumer","inputs":{"x":"producer"},"output_codec":{"id":"json","version":1,"max_bytes":8}}]}"#;
        let plan = Plan::read(&raw[..]).unwrap();
        let graph = Graph::new(&plan).unwrap();
        let entry = &graph.entries[1];
        let objects = graph.objects.as_ref().unwrap();
        let scratch = Scratch::new();
        let cas = scratch.cas();
        let reference = cas.install(&b"{}"[..], 8, deadline()).unwrap();
        let outcome = ResultBundle::new(
            WS,
            ProposedOutcome::Succeeded {
                returned: Some(ReturnValue::Artifact(reference.clone())),
                outputs: vec![],
                checks: vec![],
            },
        )
        .unwrap()
        .outcome_digest();
        let claim = Admission {
            fence: Fence {
                deployment: Deployment {
                    namespace: WS.into(),
                    incarnation: "test".into(),
                },
                invocation: entry.invocation.id.clone(),
                worker_incarnation: "worker".into(),
                attempt: "attempt".into(),
                epoch: 1,
            },
            invocation: entry.invocation.clone(),
            lease_until_ms: i64::MAX,
            predecessors: vec![PredecessorEvidence {
                task: "producer".into(),
                commit: "commit".into(),
                outcome,
            }],
        };
        for mismatch in ["none", "outcome", "launch", "contract", "corrupt"] {
            let mut claim = claim.clone();
            let mut selected = entry.invocation.id.clone();
            match mismatch {
                "outcome" => {
                    claim.predecessors[0].outcome =
                        flow_model::identity::blob_digest(b"other outcome")
                }
                "launch" => selected.revision = flow_model::identity::blob_digest(b"other plan"),
                "contract" => {
                    claim.invocation.output_contract =
                        flow_model::identity::blob_digest(b"other contract")
                }
                "corrupt" => {
                    let blob = scratch.blob(&reference);
                    use std::os::unix::fs::PermissionsExt;
                    std::fs::set_permissions(&blob, std::fs::Permissions::from_mode(0o600))
                        .unwrap();
                    std::fs::write(blob, b"[]").unwrap();
                }
                _ => (),
            }
            let checked = Cell::new(0);
            let dispatched = Cell::new(false);
            let result = stage_and_exchange(
                entry,
                (Default::default(), [("producer", reference.clone())].into()),
                Some(objects),
                Some(InputResolver::Local(&cas)),
                deadline(),
                (
                    || Ok(()),
                    |producer, verified| {
                        checked.set(checked.get() + 1);
                        verify_retained_json(&claim, &selected, objects, producer, verified)
                    },
                ),
                |request, descriptors| {
                    dispatched.set(true);
                    assert_eq!(
                        request.object_io.as_ref().unwrap().inputs["x"].codec,
                        &objects.outputs["producer"]
                    );
                    assert_eq!(fs::fcntl_get_seals(&descriptors[0]).unwrap(), CONTENT_SEALS);
                    Ok(AttemptReply::Object(0))
                },
            );
            match mismatch {
                "none" => assert!(matches!(result, Ok(StagedReply::Object(..)))),
                "corrupt" => assert!(matches!(
                    result,
                    Ok(StagedReply::Other(AttemptReply::ObjectFailed(
                        ObjectFailure::InputRead
                    )))
                )),
                _ => assert!(matches!(result, Err(Error::RetainedDecoder))),
            }
            assert_eq!(checked.get(), usize::from(mismatch != "corrupt"));
            assert_eq!(dispatched.get(), mismatch == "none");
        }
    }

    #[test]
    fn input_is_an_exact_read_only_sealed_copy_with_independent_cursors() {
        let scratch = Scratch::new();
        let cas = scratch.cas();
        let payload = (0..131_078).map(|i| (i % 251) as u8).collect::<Vec<_>>();
        let limit = payload.len() as u64;
        let reference = cas.install(&payload[..], limit, deadline()).unwrap();
        let resolver = InputResolver::Local(&cas);
        let input = StagedObject::input(resolver, &reference, limit, deadline()).unwrap();
        assert!(
            rustix::io::fcntl_getfd(&input.0)
                .unwrap()
                .contains(rustix::io::FdFlags::CLOEXEC)
        );
        assert_eq!(fs::fcntl_get_seals(&input.0).unwrap(), CONTENT_SEALS);
        let mut reader = File::from(input.reader().unwrap());
        let mut alias = File::from(input.reader().unwrap());
        let stage_meta = reader.metadata().unwrap();
        let blob_meta = std::fs::metadata(scratch.blob(&reference)).unwrap();
        assert_ne!(
            (stage_meta.dev(), stage_meta.ino()),
            (blob_meta.dev(), blob_meta.ino())
        );
        assert_eq!(
            fs::fcntl_getfl(&reader).unwrap() & OFlags::ACCMODE,
            OFlags::RDONLY
        );
        assert!(reader.write_all(b"!").is_err());
        let mut actual = Vec::new();
        reader.read_to_end(&mut actual).unwrap();
        assert_eq!(actual, payload);
        actual.clear();
        alias.read_to_end(&mut actual).unwrap();
        assert_eq!(actual, payload);

        // Requesting an oversized or same-length corrupted CAS object never
        // returns a stage that the caller could pass to a worker.
        assert!(StagedObject::input(resolver, &reference, limit - 1, deadline()).is_err());
        let blob = scratch.blob(&reference);
        std::fs::remove_file(&blob).unwrap();
        std::fs::write(&blob, vec![0; payload.len()]).unwrap();
        std::fs::set_permissions(&blob, Permissions::from_mode(0o400)).unwrap();
        assert!(StagedObject::input(resolver, &reference, limit, deadline()).is_err());
    }

    #[test]
    fn copy_rechecks_the_named_entry_after_writing_to_its_private_sink() {
        struct RenameOnWrite(PathBuf);
        impl Write for RenameOnWrite {
            fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
                let renamed = self.0.with_extension("old");
                std::fs::rename(&self.0, renamed)?;
                std::fs::write(&self.0, bytes)?;
                std::fs::set_permissions(&self.0, Permissions::from_mode(0o400))?;
                Ok(bytes.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        let scratch = Scratch::new();
        let cas = scratch.cas();
        let reference = cas.install(&b"exact"[..], 5, deadline()).unwrap();
        assert_eq!(
            cas.copy_verified(
                &reference,
                RenameOnWrite(scratch.blob(&reference)),
                5,
                deadline()
            ),
            Err(flow_model::Error("ARTIFACT_CHANGED_DURING_VERIFY"))
        );
    }

    #[test]
    fn output_is_frozen_before_install_and_failures_never_install_oversized_bytes() {
        let scratch = Scratch::new();
        let cas = scratch.cas();
        let oversized = StagedObject::output(8).unwrap();
        let worker = File::from(oversized.writer().unwrap());
        assert!(worker.set_len(1024).is_err());
        assert!(worker.set_len(0).is_err());
        assert!(worker.write_at(b"!", 8).is_err());
        assert!(matches!(
            oversized.freeze(8, 9),
            Err(ObjectFailure::SizeLimit)
        ));
        assert_eq!(std::fs::read_dir(scratch.0.join(WS)).unwrap().count(), 0);

        let expired = StagedObject::output(8).unwrap();
        assert!(matches!(
            expired.freeze(8, 0).unwrap().install(&cas, Instant::now()),
            Err(ObjectFailure::OutputWrite)
        ));
        assert_eq!(std::fs::read_dir(scratch.0.join(WS)).unwrap().count(), 0);

        let output = StagedObject::output(16).unwrap();
        let mut worker = File::from(output.writer().unwrap());
        worker.write_all(b"\0\xffoutput").unwrap();
        worker.write_all(b"discard").unwrap();
        let cursor = worker.stream_position().unwrap();
        let reference = output
            .freeze(16, 8)
            .unwrap()
            .install(&cas, deadline())
            .unwrap();
        assert_eq!(worker.stream_position().unwrap(), cursor);
        assert!(worker.write_all(b"!").is_err());
        assert!(worker.set_len(0).is_err());
        assert_eq!(
            cas.read_verified(&reference, 8, deadline()).unwrap(),
            b"\0\xffoutput"
        );

        let empty = StagedObject::output(8)
            .unwrap()
            .freeze(8, 0)
            .unwrap()
            .install(&cas, deadline())
            .unwrap();
        assert_eq!(cas.read_verified(&empty, 8, deadline()).unwrap(), b"");
    }

    #[test]
    fn live_writable_mapping_prevents_install() {
        let scratch = Scratch::new();
        let _cas = scratch.cas();
        let output = StagedObject::output(8).unwrap();
        let mut holder = Command::new("python3")
            .args(["-I", "-S", "-c", "import mmap, time; view = mmap.mmap(0, 8); print('ready', flush=True); time.sleep(5)"])
            .stdin(Stdio::from(output.writer().unwrap())).stdout(Stdio::piped())
            .spawn().unwrap();
        let mut ready = String::new();
        let result = BufReader::new(holder.stdout.take().unwrap()).read_line(&mut ready);
        let frozen = output.freeze(8, 1);
        let _ = holder.kill();
        holder.wait().unwrap();
        result.unwrap();
        assert_eq!(ready, "ready\n");
        assert!(matches!(frozen, Err(ObjectFailure::OutputWrite)));
        assert_eq!(std::fs::read_dir(scratch.0.join(WS)).unwrap().count(), 0);
    }
}
