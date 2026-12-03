//! Shared ordinary output extent preparation and sealed-prefix CAS installation.
use crate::native_artifacts::LocalArtifacts;
use flow_model::{artifact_ref::ArtifactRef, ordinary_object::ObjectFailure};
use rustix::fs::{self, SealFlags};
use std::{
    fs::File,
    io::{self, Read},
    os::unix::fs::FileExt,
    time::Instant,
};

const EXTENT_SEALS: SealFlags = SealFlags::GROW.union(SealFlags::SHRINK);
const CONTENT_SEALS: SealFlags = SealFlags::WRITE.union(EXTENT_SEALS).union(SealFlags::SEAL);

pub fn prepare(file: &File, limit: u64) -> std::result::Result<(), ObjectFailure> {
    file.set_len(limit)
        .map_err(|_| ObjectFailure::OutputWrite)?;
    fs::fcntl_add_seals(file, EXTENT_SEALS).map_err(|_| ObjectFailure::OutputWrite)
}

pub fn install(
    file: File,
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
    fs::fcntl_add_seals(&file, CONTENT_SEALS).map_err(|_| ObjectFailure::OutputWrite)?;
    if fs::fcntl_get_seals(&file).map_err(|_| ObjectFailure::OutputWrite)? != CONTENT_SEALS
        || file
            .metadata()
            .map_err(|_| ObjectFailure::OutputWrite)?
            .len()
            != limit
    {
        return Err(ObjectFailure::OutputWrite);
    }
    cas.install(
        Prefix {
            file,
            offset: 0,
            size,
        },
        size,
        deadline,
    )
    .map_err(|_| ObjectFailure::OutputWrite)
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
