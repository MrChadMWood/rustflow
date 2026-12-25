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

use crate::{
    ArtifactError, ArtifactRef, ArtifactStore, Result, StoredObject, copy_verified, digest_hex,
    digest_of, expect, list_bounds, random_hex, unix_ms,
};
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

    fn list(&self, after: Option<&str>, limit: u32) -> Result<Vec<StoredObject>> {
        let limit = list_bounds(after, limit)?;
        let after = after.map(|digest| digest["sha256:".len()..].to_owned());
        let objects = self.root.join(OBJECTS);
        let mut shards: Vec<String> = fs::read_dir(&objects)
            .map_err(local)?
            .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
            .filter(|name| {
                name.len() == 2
                    && name
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            })
            .collect();
        shards.sort_unstable();
        let mut found = Vec::new();
        for shard in shards {
            if after
                .as_deref()
                .is_some_and(|after| shard.as_str() < &after[..2])
            {
                continue;
            }
            let directory = objects.join(&shard);
            let mut names: Vec<(String, String)> = fs::read_dir(&directory)
                .map_err(local)?
                .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
                .filter_map(|name| {
                    let hex = format!("{shard}{name}");
                    digest_of(&hex).map(|digest| (hex, digest))
                })
                .filter(|(hex, _)| after.as_deref().is_none_or(|after| hex.as_str() > after))
                .collect();
            names.sort_unstable();
            for (hex, digest) in names {
                let meta = match fs::symlink_metadata(self.object_path(&hex)) {
                    Ok(meta) if meta.is_file() => meta,
                    // Removed since the directory was read, or not an object.
                    Ok(_) => continue,
                    Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                    Err(error) => return Err(local(error)),
                };
                found.push(StoredObject {
                    digest,
                    size: meta.len(),
                    modified_at_ms: meta.modified().map_or(0, unix_ms),
                });
                if found.len() == limit {
                    return Ok(found);
                }
            }
        }
        Ok(found)
    }

    fn delete(&self, digest: &str) -> Result<()> {
        let hex = digest_hex(digest)?;
        let path = self.object_path(hex);
        match fs::remove_file(&path) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(local(error)),
        }
        // The removal survives a crash before the caller records it.
        sync_dir(path.parent().expect("objects live in a shard directory")).map_err(local)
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
