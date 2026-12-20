//! A content-addressed directory.
//!
//! Layout under the root:
//!
//! ```text
//! store-id                 the identity, written once
//! tmp/<random>             writes in progress; never read
//! sha256/<aa>/<62 hex>     one immutable object per digest
//! ```
//!
//! An object appears under `sha256/` only by an atomic rename of a fully
//! written, synced and verified temporary file, followed by a sync of the
//! directory, so a reader never sees a partial object and a `put` that
//! returned survives a power loss. A crash can leave files in `tmp/`; they
//! are garbage that nothing reads.
//!
//! The root may be a directory shared between hosts. Every process that
//! opens the same directory reads the same `store-id`, so they agree on the
//! identity; hosts that do not share the directory get different identities
//! and guard 8 keeps a consumer away from a store it cannot read.

use crate::{ArtifactError, ArtifactRef, ArtifactStore, Result, copy_verified, expect, random_hex};
use flow_model::native_task::valid_key;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

const IDENTITY_FILE: &str = "store-id";
const OBJECTS: &str = "sha256";
const TMP: &str = "tmp";

#[derive(Debug, Clone)]
pub struct LocalCas {
    root: PathBuf,
    identity: String,
}

fn local(error: io::Error) -> ArtifactError {
    ArtifactError::Unreachable(format!("local store: {error}"))
}

fn sync_dir(path: &Path) -> io::Result<()> {
    File::open(path)?.sync_all()
}

fn create_dir(path: &Path) -> io::Result<bool> {
    match fs::DirBuilder::new().mode(0o700).create(path) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => Ok(false),
        Err(error) => Err(error),
    }
}

impl LocalCas {
    /// Open the store at `root`, creating the directory and its identity on
    /// first use. Safe to call from several processes at once.
    pub fn open(root: &Path) -> Result<Self> {
        fs::create_dir_all(root).map_err(local)?;
        for name in [OBJECTS, TMP] {
            create_dir(&root.join(name)).map_err(local)?;
        }
        let path = root.join(IDENTITY_FILE);
        let identity = match fs::read_to_string(&path) {
            Ok(identity) => identity,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                // Written whole under a private name and linked into place:
                // of several first openers exactly one identity wins.
                let fresh = format!("local-{}", random_hex().map_err(local)?);
                let partial = root
                    .join(TMP)
                    .join(format!("id-{}", random_hex().map_err(local)?));
                let mut file = File::options()
                    .write(true)
                    .create_new(true)
                    .mode(0o600)
                    .open(&partial)
                    .map_err(local)?;
                file.write_all(fresh.as_bytes()).map_err(local)?;
                file.sync_all().map_err(local)?;
                let linked = fs::hard_link(&partial, &path);
                let _ = fs::remove_file(&partial);
                match linked {
                    Ok(()) => sync_dir(root).map_err(local)?,
                    Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
                    Err(error) => return Err(local(error)),
                }
                fs::read_to_string(&path).map_err(local)?
            }
            Err(error) => return Err(local(error)),
        };
        if !valid_key(&identity) {
            return Err(ArtifactError::Invalid(
                "the store identity file is malformed",
            ));
        }
        Ok(Self {
            root: root.to_owned(),
            identity,
        })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Where the object of a digest (as 64 hex characters) lives.
    pub fn object_path(&self, hex: &str) -> PathBuf {
        self.root.join(OBJECTS).join(&hex[..2]).join(&hex[2..])
    }

    fn present(&self, path: &Path, digest: &str, size: u64) -> bool {
        File::open(path).is_ok_and(|mut file| {
            copy_verified(&mut file, &mut io::sink(), digest, size).unwrap_or(false)
        })
    }
}

impl ArtifactStore for LocalCas {
    fn identity(&self) -> &str {
        &self.identity
    }

    fn put(&self, digest: &str, size: u64, source: &mut dyn Read) -> Result<ArtifactRef> {
        let artifact = ArtifactRef {
            store: self.identity.clone(),
            digest: digest.to_owned(),
            size: i64::try_from(size)
                .map_err(|_| ArtifactError::Invalid("the size is too large"))?,
        };
        let (hex, _) = expect(&self.identity, &artifact)?;
        let path = self.object_path(&hex);
        let partial = self
            .root
            .join(TMP)
            .join(format!("{hex}.{}", random_hex().map_err(local)?));
        let written = (|| {
            let mut file = File::options()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&partial)
                .map_err(local)?;
            // The source is always consumed and checked, so a caller's
            // wrong bytes are refused even when the object already exists.
            if !copy_verified(source, &mut file, digest, size).map_err(local)? {
                return Err(ArtifactError::Corrupt);
            }
            if self.present(&path, digest, size) {
                return Ok(());
            }
            file.sync_all().map_err(local)?;
            let shard = path.parent().expect("objects live in a shard directory");
            if create_dir(shard).map_err(local)? {
                sync_dir(&self.root.join(OBJECTS)).map_err(local)?;
            }
            // Replaces an object that no longer verifies.
            fs::rename(&partial, &path).map_err(local)?;
            sync_dir(shard).map_err(local)
        })();
        let _ = fs::remove_file(&partial);
        written.map(|()| artifact)
    }

    fn read(&self, artifact: &ArtifactRef, sink: &mut dyn Write) -> Result<()> {
        let (hex, size) = expect(&self.identity, artifact)?;
        let mut file = match File::open(self.object_path(&hex)) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return Err(ArtifactError::Missing);
            }
            Err(error) => return Err(local(error)),
        };
        match copy_verified(&mut file, sink, &artifact.digest, size) {
            Ok(true) => Ok(()),
            Ok(false) => Err(ArtifactError::Corrupt),
            Err(error) => Err(local(error)),
        }
    }

    fn probe(&self, artifact: &ArtifactRef) -> Result<()> {
        let (hex, size) = expect(&self.identity, artifact)?;
        match fs::metadata(self.object_path(&hex)) {
            Ok(meta) if meta.is_file() && meta.len() == size => Ok(()),
            Ok(_) => Err(ArtifactError::Corrupt),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Err(ArtifactError::Missing),
            Err(error) => Err(local(error)),
        }
    }
}
