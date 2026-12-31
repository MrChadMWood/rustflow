use flow_model::{Error, artifact_ref::ArtifactRef, identity::blob_digest};
use flow_store::artifact_verification::{
    S3ReadIdentity, S3VersionRead, S3VersionReadError, S3VersionReader, read_configured_s3_version,
    read_configured_s3_version_into, verify_configured_s3_version, verify_content, verify_s3_read,
};
use flow_store::native_artifacts::unbounded_deadline;
use std::{
    cell::Cell,
    io::{self, Read, Write},
    time::{Duration, Instant},
};

const WORKSPACE: &str = "workspace:r128:0123456789abcdef0123456789abcdef";

fn deadline() -> Instant {
    unbounded_deadline()
}

struct MustNotRead;

impl Read for MustNotRead {
    fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
        panic!("read before validation")
    }
}

#[test]
fn exact_content_requires_full_length_digest_and_eof() {
    let bytes = vec![0x4e; 70_000];
    let reference =
        ArtifactRef::local(WORKSPACE, &blob_digest(&bytes), bytes.len() as u64).unwrap();
    assert_eq!(
        verify_content(&reference, bytes.as_slice(), 70_000, deadline()),
        Ok(())
    );
    assert_eq!(
        verify_content(&reference, &bytes[..69_999], 70_000, deadline()),
        Err(Error("ARTIFACT_LENGTH_MISMATCH"))
    );
    assert_eq!(
        verify_content(&reference, MustNotRead, 69_999, deadline()),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(
        verify_content(&reference, MustNotRead, 70_000, Instant::now()),
        Err(Error("ARTIFACT_DEADLINE"))
    );
    let oversized = bytes.as_slice().chain(io::repeat(0xff));
    assert_eq!(
        verify_content(&reference, oversized, 70_000, deadline()),
        Err(Error("ARTIFACT_LENGTH_MISMATCH"))
    );
    let mut modified = bytes;
    modified[65_536] ^= 1;
    assert_eq!(
        verify_content(&reference, modified.as_slice(), 70_000, deadline()),
        Err(Error("ARTIFACT_DIGEST_MISMATCH"))
    );
    let empty = ArtifactRef::local(WORKSPACE, &blob_digest(b""), 0).unwrap();
    assert_eq!(verify_content(&empty, &b""[..], 0, deadline()), Ok(()));
    assert_eq!(
        verify_content(&empty, &b"x"[..], 0, deadline()),
        Err(Error("ARTIFACT_LENGTH_MISMATCH"))
    );
}

#[test]
fn s3_requires_the_pinned_object_even_if_versions_contain_identical_bytes() {
    let body = &b"data"[..];
    let digest = blob_digest(body);
    let reference = ArtifactRef::s3(WORKSPACE, &digest, 4, "managed-bucket", "version01").unwrap();
    let object = reference.s3_object().unwrap();
    let selection = |version| S3ReadIdentity {
        bucket: object.bucket,
        key: &object.key,
        requested_version_id: Some("version01"),
        returned_version_id: version,
    };
    assert_eq!(
        verify_s3_read(
            &reference,
            selection(Some("version01")),
            body,
            4,
            deadline()
        ),
        Ok(())
    );
    assert_eq!(
        verify_s3_read(
            &reference,
            selection(Some("version02")),
            body,
            4,
            deadline()
        ),
        Err(Error("ARTIFACT_OBJECT_MISMATCH"))
    );
    assert_eq!(
        verify_s3_read(&reference, selection(None), MustNotRead, 4, deadline()),
        Err(Error("ARTIFACT_OBJECT_MISMATCH"))
    );
    let latest = S3ReadIdentity {
        requested_version_id: None,
        ..selection(Some("version01"))
    };
    assert_eq!(
        verify_s3_read(&reference, latest, MustNotRead, 4, deadline()),
        Err(Error("ARTIFACT_OBJECT_MISMATCH"))
    );
    assert_eq!(
        verify_s3_read(
            &reference,
            selection(Some("version01")),
            &b"evil"[..],
            4,
            deadline()
        ),
        Err(Error("ARTIFACT_DIGEST_MISMATCH"))
    );
    for (bucket, key) in [
        ("other-bucket", object.key.as_str()),
        (object.bucket, "staging/pending"),
    ] {
        let wrong = S3ReadIdentity {
            bucket,
            key,
            ..selection(Some("version01"))
        };
        assert_eq!(
            verify_s3_read(&reference, wrong, MustNotRead, 4, deadline()),
            Err(Error("ARTIFACT_OBJECT_MISMATCH"))
        );
    }
    let local = ArtifactRef::local(WORKSPACE, &digest, 4).unwrap();
    assert_eq!(
        verify_s3_read(
            &local,
            selection(Some("version01")),
            MustNotRead,
            4,
            deadline()
        ),
        Err(Error("ARTIFACT_BACKEND_MISMATCH"))
    );
}

struct ConfiguredReader<'a, R> {
    reference: &'a ArtifactRef,
    gets: Cell<usize>,
    deadline: Instant,
    workspace: &'a str,
    result: Result<(Option<&'a str>, R), S3VersionReadError>,
}

impl<R: Read + Clone> S3VersionReader for ConfiguredReader<'_, R> {
    type Body = R;

    fn workspace(&self) -> &str {
        self.workspace
    }

    fn bucket(&self) -> &str {
        "managed-bucket"
    }

    fn get_version(
        &self,
        key: &str,
        version: &str,
        limit: u64,
        deadline: Instant,
    ) -> Result<S3VersionRead<Self::Body>, S3VersionReadError> {
        let expected = self.reference.s3_object().unwrap();
        assert_eq!((key, version), (expected.key.as_str(), expected.version_id));
        assert_eq!(
            (limit, deadline),
            (self.reference.byte_count(), self.deadline)
        );
        self.gets.set(self.gets.get() + 1);
        self.result.clone().map(|(version, body)| S3VersionRead {
            returned_version_id: version.map(String::from),
            body,
        })
    }
}

#[test]
fn configured_verify_and_read_share_one_exact_get_and_reject_the_same_failures() {
    let reference =
        ArtifactRef::s3(WORKSPACE, &blob_digest(b"good"), 4, "managed-bucket", "pin").unwrap();
    for (response, expected) in [
        (Ok((Some("pin"), &b"good"[..])), Ok(())),
        (
            Ok((Some("other"), &b"good"[..])),
            Err(Error("ARTIFACT_OBJECT_MISMATCH")),
        ),
        (
            Ok((Some("pin"), &b"evil"[..])),
            Err(Error("ARTIFACT_DIGEST_MISMATCH")),
        ),
        (
            Ok((Some("pin"), &b"good!"[..])),
            Err(Error("ARTIFACT_LENGTH_MISMATCH")),
        ),
        (
            Ok((None, &b"good"[..])),
            Err(Error("ARTIFACT_OBJECT_MISMATCH")),
        ),
        (
            Err(S3VersionReadError::MissingVersion),
            Err(Error("ARTIFACT_UNAVAILABLE")),
        ),
        (
            Err(S3VersionReadError::Unverified),
            Err(Error("ARTIFACT_IO")),
        ),
    ] {
        let reader = ConfiguredReader {
            reference: &reference,
            gets: Cell::new(0),
            deadline: deadline(),
            workspace: WORKSPACE,
            result: response,
        };
        assert_eq!(
            read_configured_s3_version(&reader, &reference, 4, reader.deadline),
            expected.map(|_| b"good".to_vec())
        );
        assert_eq!(reader.gets.get(), 1);
        assert_eq!(
            verify_configured_s3_version(&reader, &reference, 4, reader.deadline),
            expected
        );
        assert_eq!(reader.gets.get(), 2);
    }

    let mut reader = ConfiguredReader {
        reference: &reference,
        gets: Cell::new(0),
        deadline: deadline(),
        workspace: "wrong",
        result: Ok((Some("pin"), &b"good"[..])),
    };
    assert_eq!(
        read_configured_s3_version(&reader, &reference, 4, reader.deadline),
        Err(Error("ARTIFACT_STORAGE_MISMATCH"))
    );
    reader.workspace = WORKSPACE;
    assert_eq!(
        read_configured_s3_version(&reader, &reference, 3, reader.deadline),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(
        read_configured_s3_version(&reader, &reference, 4, Instant::now()),
        Err(Error("ARTIFACT_DEADLINE"))
    );
    assert_eq!(reader.gets.get(), 0);
}

#[derive(Clone)]
struct CountedBody<'a> {
    unread: &'a [u8],
    reads: &'a Cell<usize>,
    consumed: &'a Cell<usize>,
}

impl Read for CountedBody<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.reads.set(self.reads.get() + 1);
        let count = self.unread.read(buffer)?;
        self.consumed.set(self.consumed.get() + count);
        Ok(count)
    }
}

#[derive(Default)]
struct StageProbe {
    writes: Cell<usize>,
    written: Cell<usize>,
    flushes: Cell<usize>,
    dropped: Cell<bool>,
}

#[derive(Clone, Copy)]
enum SinkMode {
    Accept,
    RefuseWrite,
    ZeroWrite,
    RefuseFlush,
    ExpireOnWrite(Instant),
}

struct PrivateStage<'a> {
    bytes: Vec<u8>,
    probe: &'a StageProbe,
    mode: SinkMode,
}

impl Write for PrivateStage<'_> {
    fn write(&mut self, chunk: &[u8]) -> io::Result<usize> {
        self.probe.writes.set(self.probe.writes.get() + 1);
        match self.mode {
            SinkMode::RefuseWrite => return Err(io::ErrorKind::PermissionDenied.into()),
            SinkMode::ZeroWrite => return Ok(0),
            SinkMode::ExpireOnWrite(deadline) => {
                while Instant::now() < deadline {
                    std::thread::sleep(deadline.saturating_duration_since(Instant::now()));
                }
                return Err(io::ErrorKind::Interrupted.into());
            }
            SinkMode::Accept | SinkMode::RefuseFlush => {}
        }
        // Exercise partial writes without limiting the verifier's stream reads.
        let count = chunk.len().min(4096);
        self.bytes.extend_from_slice(&chunk[..count]);
        self.probe.written.set(self.bytes.len());
        Ok(count)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.probe.flushes.set(self.probe.flushes.get() + 1);
        match self.mode {
            SinkMode::RefuseFlush => Err(io::ErrorKind::PermissionDenied.into()),
            _ => Ok(()),
        }
    }
}

impl Drop for PrivateStage<'_> {
    fn drop(&mut self) {
        self.probe.dropped.set(true);
    }
}

#[test]
fn configured_s3_sink_returns_the_verified_stage_after_one_get() {
    let payload = vec![0x42; 70_000];
    for bytes in [&payload[..], &[][..]] {
        let size = bytes.len() as u64;
        let reference = ArtifactRef::s3(
            WORKSPACE,
            &blob_digest(bytes),
            size,
            "managed-bucket",
            "pin",
        )
        .unwrap();
        let reader = ConfiguredReader {
            reference: &reference,
            gets: Cell::new(0),
            deadline: deadline(),
            workspace: WORKSPACE,
            result: Ok((Some("pin"), bytes)),
        };
        let probe = StageProbe::default();
        let stage = PrivateStage {
            bytes: Vec::new(),
            probe: &probe,
            mode: SinkMode::Accept,
        };
        let verified_stage =
            read_configured_s3_version_into(&reader, &reference, size, reader.deadline, stage)
                .unwrap();
        assert_eq!(verified_stage.bytes.as_slice(), bytes);
        assert_eq!(reader.gets.get(), 1);
        assert_eq!(probe.flushes.get(), 1);
        assert!(!probe.dropped.get());
    }
}

#[test]
fn configured_s3_sink_discards_failed_stages_without_a_second_get() {
    let reference =
        ArtifactRef::s3(WORKSPACE, &blob_digest(b"good"), 4, "managed-bucket", "pin").unwrap();
    // (reads, bytes read, bytes written, flushes) distinguish failures before
    // staging, partial or unverified staging, and failure to flush the sink.
    for (version, bytes, mode, code, activity) in [
        (
            "other",
            &b"good"[..],
            SinkMode::Accept,
            "ARTIFACT_OBJECT_MISMATCH",
            (0, 0, 0, 0),
        ),
        (
            "pin",
            b"evil",
            SinkMode::Accept,
            "ARTIFACT_DIGEST_MISMATCH",
            (2, 4, 4, 0),
        ),
        (
            "pin",
            b"goo",
            SinkMode::Accept,
            "ARTIFACT_LENGTH_MISMATCH",
            (2, 3, 3, 0),
        ),
        (
            "pin",
            b"good!!!",
            SinkMode::Accept,
            "ARTIFACT_LENGTH_MISMATCH",
            (1, 5, 0, 0),
        ),
        (
            "pin",
            b"good",
            SinkMode::RefuseWrite,
            "ARTIFACT_IO",
            (1, 4, 0, 0),
        ),
        (
            "pin",
            b"good",
            SinkMode::ZeroWrite,
            "ARTIFACT_IO",
            (1, 4, 0, 0),
        ),
        (
            "pin",
            b"good",
            SinkMode::RefuseFlush,
            "ARTIFACT_IO",
            (2, 4, 4, 1),
        ),
    ] {
        let reads = Cell::new(0);
        let consumed = Cell::new(0);
        let reader = ConfiguredReader {
            reference: &reference,
            gets: Cell::new(0),
            deadline: deadline(),
            workspace: WORKSPACE,
            result: Ok((
                Some(version),
                CountedBody {
                    unread: bytes,
                    reads: &reads,
                    consumed: &consumed,
                },
            )),
        };
        let probe = StageProbe::default();
        let stage = PrivateStage {
            bytes: Vec::new(),
            probe: &probe,
            mode,
        };
        let result =
            read_configured_s3_version_into(&reader, &reference, 4, reader.deadline, stage);
        assert_eq!(result.err(), Some(Error(code)), "{code}");
        assert_eq!(reader.gets.get(), 1);
        assert_eq!(
            (
                reads.get(),
                consumed.get(),
                probe.written.get(),
                probe.flushes.get(),
            ),
            activity,
            "{code}"
        );
        assert!(probe.dropped.get());
    }
}

#[test]
fn configured_s3_sink_enforces_preflight_and_write_deadlines() {
    let reference =
        ArtifactRef::s3(WORKSPACE, &blob_digest(b"good"), 4, "managed-bucket", "pin").unwrap();
    let reads = Cell::new(0);
    let consumed = Cell::new(0);
    let reader = ConfiguredReader {
        reference: &reference,
        gets: Cell::new(0),
        deadline: Instant::now() + Duration::from_millis(500),
        workspace: WORKSPACE,
        result: Ok((
            Some("pin"),
            CountedBody {
                unread: b"good",
                reads: &reads,
                consumed: &consumed,
            },
        )),
    };
    let probe = StageProbe::default();
    let stage = || PrivateStage {
        bytes: Vec::new(),
        probe: &probe,
        mode: SinkMode::ExpireOnWrite(reader.deadline),
    };
    assert_eq!(
        read_configured_s3_version_into(&reader, &reference, 3, reader.deadline, stage()).err(),
        Some(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(
        read_configured_s3_version_into(&reader, &reference, 4, Instant::now(), stage()).err(),
        Some(Error("ARTIFACT_DEADLINE"))
    );
    assert_eq!(reader.gets.get(), 0);
    assert_eq!(reads.get(), 0);
    assert_eq!(probe.writes.get(), 0);
    probe.dropped.set(false);

    assert_eq!(
        read_configured_s3_version_into(&reader, &reference, 4, reader.deadline, stage()).err(),
        Some(Error("ARTIFACT_DEADLINE"))
    );
    assert_eq!(reader.gets.get(), 1);
    assert_eq!(reads.get(), 1);
    assert_eq!(probe.writes.get(), 1);
    assert_eq!(probe.flushes.get(), 0);
    assert!(probe.dropped.get());
}

#[test]
#[cfg(target_os = "linux")]
fn local_reference_does_not_resolve_staging_or_cross_workspace() {
    use flow_store::{Snapshot, initialize};
    use std::{
        fs::{self, DirBuilder, OpenOptions},
        io::Write,
        os::unix::fs::{DirBuilderExt, OpenOptionsExt, symlink},
    };

    let id = format!(
        "{:032x}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let root = std::env::temp_dir()
        .canonicalize()
        .unwrap()
        .join(format!("flow-artifact-{}-{id}", std::process::id()));
    DirBuilder::new().mode(0o700).create(&root).unwrap();
    let path = root.join("workspace");
    let profile = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux-dx008.json"),
        true,
    )
    .unwrap();
    let init = initialize(&path, &format!("command:r128:{id}"), &profile).unwrap();
    let workspace = init["workspace_id"].as_str().unwrap();
    let digest = blob_digest(b"good");
    let reference = ArtifactRef::local(workspace, &digest, 4).unwrap();
    let installed = path.join(reference.local_blob_name().unwrap());
    let stage = path.join("artifact.stage.pending");
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&stage)
        .unwrap();
    file.write_all(b"good").unwrap();
    file.sync_all().unwrap();
    drop(file);
    let snapshot = Snapshot::open(&path, &profile).unwrap();
    let before = snapshot.summary().unwrap();
    assert_eq!(
        snapshot.verify_local_artifact(&reference),
        Err(Error("ARTIFACT_UNAVAILABLE"))
    );

    symlink(&stage, &installed).unwrap();
    assert!(snapshot.verify_local_artifact(&reference).is_err());
    fs::remove_file(&installed).unwrap();

    // Seed a physically installed orphan without any result transaction. This
    // fixture is not an exercise of the production installer or crash durability.
    fs::rename(&stage, &installed).unwrap();
    assert_eq!(snapshot.verify_local_artifact(&reference), Ok(()));
    let other = ArtifactRef::local(WORKSPACE, &digest, 4).unwrap();
    assert_eq!(
        snapshot.verify_local_artifact(&other),
        Err(Error("ARTIFACT_WORKSPACE_MISMATCH"))
    );
    let short = ArtifactRef::local(workspace, &digest, 3).unwrap();
    assert_eq!(
        snapshot.verify_local_artifact(&short),
        Err(Error("ARTIFACT_LENGTH_MISMATCH"))
    );
    fs::write(&installed, b"evil").unwrap();
    assert_eq!(
        snapshot.verify_local_artifact(&reference),
        Err(Error("ARTIFACT_DIGEST_MISMATCH"))
    );
    drop(snapshot);
    assert_eq!(
        Snapshot::open(&path, &profile).unwrap().summary().unwrap(),
        before
    );
    fs::remove_dir_all(root).unwrap();
}
