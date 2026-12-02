//! Anonymous object exchange with a trusted same-user Linux worker. The worker
//! must be able to open the runner's `/proc/<pid>/fd` entries from its PID/mount
//! namespaces and under host procfs/ptrace policy. This is not a sandbox.
//!
//! The byte limit bounds input copies and output admission, not what a worker
//! can write before reporting completion. Stages consume memory/swap as they
//! grow, and are not durable. Only the existing CAS installer makes bytes
//! durable; downstream native acceptance is a separate operation.

use super::{Error, Result};
use flow_model::{artifact_ref::ArtifactRef, ordinary_object::ObjectFailure};
use flow_store::native_artifacts::LocalArtifacts;
use rustix::fs::{self, MemfdFlags, Mode, SealFlags};
use std::{fs::File, io::Seek, os::fd::AsRawFd, time::Instant};

const CONTENT_SEALS: SealFlags = SealFlags::WRITE
    .union(SealFlags::GROW)
    .union(SealFlags::SHRINK)
    .union(SealFlags::SEAL);

pub(super) struct StagedObject(File);

impl StagedObject {
    pub(super) fn output() -> Result<Self> {
        let file = fs::memfd_create(
            "rustflow-ordinary-object",
            MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING,
        )
        .map_err(|_| Error::Artifact)?;
        fs::fchmod(&file, Mode::from_raw_mode(0o600)).map_err(|_| Error::Artifact)?;
        Ok(Self(file.into()))
    }

    pub(super) fn input(
        cas: &LocalArtifacts,
        reference: &ArtifactRef,
        limit: u64,
        deadline: Instant,
    ) -> Result<Self> {
        let stage = Self::output()?;
        cas.copy_verified(reference, &stage.0, limit, deadline)
            .map_err(|_| Error::Artifact)?;
        fs::fcntl_add_seals(&stage.0, CONTENT_SEALS).map_err(|_| Error::Artifact)?;
        if Instant::now() >= deadline {
            return Err(Error::Artifact);
        }
        Ok(stage)
    }

    /// Runner-generated handle to this stage (never to a CAS inode). Keep
    /// `self` alive throughout the exchange; the path is neither a persistent
    /// reference nor an inherited descriptor, and must not be accepted back.
    pub(super) fn worker_path(&self) -> String {
        format!("/proc/{}/fd/{}", std::process::id(), self.0.as_raw_fd())
    }

    pub(super) fn install(
        mut self,
        cas: &LocalArtifacts,
        limit: u64,
        deadline: Instant,
    ) -> std::result::Result<ArtifactRef, ObjectFailure> {
        // Freeze the inode before measuring or reading it, including against
        // descriptors the worker (or a descendant) might still have open.
        fs::fcntl_add_seals(&self.0, CONTENT_SEALS).map_err(|_| ObjectFailure::OutputWrite)?;
        if self
            .0
            .metadata()
            .map_err(|_| ObjectFailure::OutputWrite)?
            .len()
            > limit
        {
            return Err(ObjectFailure::SizeLimit);
        }
        self.0.rewind().map_err(|_| ObjectFailure::OutputWrite)?;
        cas.install(self.0, limit, deadline)
            .map_err(|_| ObjectFailure::OutputWrite)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        fs::{DirBuilder, OpenOptions, Permissions},
        io::{self, Write},
        os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt},
        path::PathBuf,
        process::Command,
        sync::atomic::{AtomicUsize, Ordering},
        time::Duration,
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

    fn deadline() -> Instant {
        Instant::now() + Duration::from_secs(10)
    }

    #[test]
    fn input_is_an_exact_sealed_copy_readable_from_a_child() {
        let scratch = Scratch::new();
        let cas = scratch.cas();
        let payload = (0..131_078).map(|i| (i % 251) as u8).collect::<Vec<_>>();
        let limit = payload.len() as u64;
        let reference = cas.install(&payload[..], limit, deadline()).unwrap();
        let input = StagedObject::input(&cas, &reference, limit, deadline()).unwrap();
        assert!(
            rustix::io::fcntl_getfd(&input.0)
                .unwrap()
                .contains(rustix::io::FdFlags::CLOEXEC)
        );
        assert_eq!(fs::fcntl_get_seals(&input.0).unwrap(), CONTENT_SEALS);
        let path = input.worker_path();
        let stage_meta = std::fs::metadata(&path).unwrap();
        let blob_meta = std::fs::metadata(scratch.blob(&reference)).unwrap();
        assert_ne!(
            (stage_meta.dev(), stage_meta.ino()),
            (blob_meta.dev(), blob_meta.ino())
        );
        let opened = Command::new("cat").arg(&path).output().unwrap();
        assert!(opened.status.success());
        assert_eq!(opened.stdout, payload);
        assert!(File::create(&path).is_err());

        // Requesting an oversized or same-length corrupted CAS object never
        // returns a stage that the caller could pass to a worker.
        assert!(StagedObject::input(&cas, &reference, limit - 1, deadline()).is_err());
        let blob = scratch.blob(&reference);
        std::fs::remove_file(&blob).unwrap();
        std::fs::write(&blob, vec![0; payload.len()]).unwrap();
        std::fs::set_permissions(&blob, Permissions::from_mode(0o400)).unwrap();
        assert!(StagedObject::input(&cas, &reference, limit, deadline()).is_err());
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
        let oversized = StagedObject::output().unwrap();
        File::create(oversized.worker_path())
            .unwrap()
            .set_len(1024)
            .unwrap();
        assert!(matches!(
            oversized.install(&cas, 8, deadline()),
            Err(ObjectFailure::SizeLimit)
        ));
        assert_eq!(std::fs::read_dir(scratch.0.join(WS)).unwrap().count(), 0);

        let expired = StagedObject::output().unwrap();
        assert!(matches!(
            expired.install(&cas, 8, Instant::now()),
            Err(ObjectFailure::OutputWrite)
        ));
        assert_eq!(std::fs::read_dir(scratch.0.join(WS)).unwrap().count(), 0);

        let output = StagedObject::output().unwrap();
        let mut worker = OpenOptions::new()
            .write(true)
            .open(output.worker_path())
            .unwrap();
        worker.write_all(b"\0\xffoutput").unwrap();
        let reference = output.install(&cas, 8, deadline()).unwrap();
        assert!(worker.write_all(b"!").is_err());
        assert!(worker.set_len(0).is_err());
        assert_eq!(
            cas.read_verified(&reference, 8, deadline()).unwrap(),
            b"\0\xffoutput"
        );
    }
}
