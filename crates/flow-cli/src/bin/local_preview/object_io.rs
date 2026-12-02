//! Attempt-owned anonymous stages, never CAS inodes. Only the existing CAS
//! installer makes bytes durable; native acceptance remains separate.

use super::{Error, Result};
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
        cas: &LocalArtifacts,
        reference: &ArtifactRef,
        limit: u64,
        deadline: Instant,
    ) -> Result<Self> {
        let stage = Self::new()?;
        cas.copy_verified(reference, &stage.0, limit, deadline)
            .map_err(|_| Error::Artifact)?;
        fs::fcntl_add_seals(&stage.0, CONTENT_SEALS).map_err(|_| Error::Artifact)?;
        if Instant::now() >= deadline {
            return Err(Error::Artifact);
        }
        Ok(stage)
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

    pub(super) fn install(
        self,
        cas: &LocalArtifacts,
        limit: u64,
        size: u64,
        deadline: Instant,
    ) -> std::result::Result<ArtifactRef, ObjectFailure> {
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
        cas.install(
            Prefix {
                file: self.0,
                offset: 0,
                size,
            },
            size,
            deadline,
        )
        .map_err(|_| ObjectFailure::OutputWrite)
    }
}

struct Prefix {
    file: File,
    offset: u64,
    size: u64,
}

impl Read for Prefix {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let want = (self.size - self.offset).min(buf.len() as u64) as usize;
        if want == 0 {
            return Ok(0);
        }
        let count = self.file.read_at(&mut buf[..want], self.offset)?;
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
    fn input_is_an_exact_read_only_sealed_copy_with_independent_cursors() {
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
        let oversized = StagedObject::output(8).unwrap();
        let worker = File::from(oversized.writer().unwrap());
        assert!(worker.set_len(1024).is_err());
        assert!(worker.set_len(0).is_err());
        assert!(worker.write_at(b"!", 8).is_err());
        assert!(matches!(
            oversized.install(&cas, 8, 9, deadline()),
            Err(ObjectFailure::SizeLimit)
        ));
        assert_eq!(std::fs::read_dir(scratch.0.join(WS)).unwrap().count(), 0);

        let expired = StagedObject::output(8).unwrap();
        assert!(matches!(
            expired.install(&cas, 8, 0, Instant::now()),
            Err(ObjectFailure::OutputWrite)
        ));
        assert_eq!(std::fs::read_dir(scratch.0.join(WS)).unwrap().count(), 0);

        let output = StagedObject::output(16).unwrap();
        let mut worker = File::from(output.writer().unwrap());
        worker.write_all(b"\0\xffoutput").unwrap();
        worker.write_all(b"discard").unwrap();
        let cursor = worker.stream_position().unwrap();
        let reference = output.install(&cas, 16, 8, deadline()).unwrap();
        assert_eq!(worker.stream_position().unwrap(), cursor);
        assert!(worker.write_all(b"!").is_err());
        assert!(worker.set_len(0).is_err());
        assert_eq!(
            cas.read_verified(&reference, 8, deadline()).unwrap(),
            b"\0\xffoutput"
        );

        let empty = StagedObject::output(8)
            .unwrap()
            .install(&cas, 8, 0, deadline())
            .unwrap();
        assert_eq!(cas.read_verified(&empty, 8, deadline()).unwrap(), b"");
    }

    #[test]
    fn live_writable_mapping_prevents_install() {
        let scratch = Scratch::new();
        let cas = scratch.cas();
        let output = StagedObject::output(8).unwrap();
        let mut holder = Command::new("python3")
            .args(["-I", "-S", "-c", "import mmap, time; view = mmap.mmap(0, 8); print('ready', flush=True); time.sleep(5)"])
            .stdin(Stdio::from(output.writer().unwrap())).stdout(Stdio::piped())
            .spawn().unwrap();
        let mut ready = String::new();
        let result = BufReader::new(holder.stdout.take().unwrap()).read_line(&mut ready);
        let install = output.install(&cas, 8, 1, deadline());
        let _ = holder.kill();
        holder.wait().unwrap();
        result.unwrap();
        assert_eq!(ready, "ready\n");
        assert_eq!(install, Err(ObjectFailure::OutputWrite));
        assert_eq!(std::fs::read_dir(scratch.0.join(WS)).unwrap().count(), 0);
    }
}
