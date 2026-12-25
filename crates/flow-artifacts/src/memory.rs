//! An in-process store for tests, with the faults a real store can show.

use crate::{
    ArtifactError, ArtifactRef, ArtifactStore, Result, StoredObject, copy_verified, digest_hex,
    expect, list_bounds,
};
use std::collections::HashMap;
use std::io::{Read, Write};
use std::sync::{Arc, Mutex};

/// A fault injected into the next `put`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PutFault {
    /// The write fails and nothing is stored.
    BeforeWrite,
    /// The bytes are stored but the caller is told the store is unreachable:
    /// the outcome of the write is unknown to it.
    AfterWrite,
}

#[derive(Debug, Default)]
struct State {
    objects: HashMap<String, Vec<u8>>,
    /// When each object was written, on [`MemoryArtifacts::set_now`]'s clock.
    modified: HashMap<String, i64>,
    now_ms: i64,
    deletes: u64,
    fault: Option<PutFault>,
    unreachable: bool,
    puts: u64,
    reads: u64,
}

/// Handles cloned from one store share its objects, like two processes
/// configured with the same bucket.
#[derive(Debug, Clone)]
pub struct MemoryArtifacts {
    identity: String,
    state: Arc<Mutex<State>>,
}

impl MemoryArtifacts {
    pub fn new(identity: &str) -> Self {
        Self {
            identity: identity.to_owned(),
            state: Arc::new(Mutex::new(State {
                now_ms: 1,
                ..State::default()
            })),
        }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    pub fn fail_next_put(&self, fault: PutFault) {
        self.state().fault = Some(fault);
    }

    /// Every operation answers `Unreachable` while set.
    pub fn set_unreachable(&self, unreachable: bool) {
        self.state().unreachable = unreachable;
    }

    /// Lose an object, as an expired or deleted key would. Returns whether
    /// it was present.
    pub fn remove(&self, digest: &str) -> bool {
        self.state().objects.remove(digest).is_some()
    }

    /// The store's clock, which stamps every write. Starts at 1.
    pub fn set_now(&self, now_ms: i64) {
        self.state().now_ms = now_ms;
    }

    /// When `digest` was last written, as `list` reports it.
    pub fn set_modified(&self, digest: &str, at_ms: i64) {
        self.state().modified.insert(digest.to_owned(), at_ms);
    }

    /// Deletes that removed an object.
    pub fn deletes(&self) -> u64 {
        self.state().deletes
    }

    /// Replace an object's bytes with others of the same length.
    pub fn corrupt(&self, digest: &str) -> bool {
        match self.state().objects.get_mut(digest) {
            Some(bytes) => {
                match bytes.first_mut() {
                    Some(first) => *first ^= 0xff,
                    None => bytes.push(0),
                }
                true
            }
            None => false,
        }
    }

    pub fn contains(&self, digest: &str) -> bool {
        self.state().objects.contains_key(digest)
    }

    /// Digests of every stored object, sorted.
    pub fn digests(&self) -> Vec<String> {
        let mut digests: Vec<_> = self.state().objects.keys().cloned().collect();
        digests.sort();
        digests
    }

    /// Writes that stored bytes, and reads that were attempted.
    pub fn puts(&self) -> u64 {
        self.state().puts
    }

    pub fn reads(&self) -> u64 {
        self.state().reads
    }

    fn reachable(&self) -> Result<()> {
        if self.state().unreachable {
            return Err(ArtifactError::Unreachable("injected outage".into()));
        }
        Ok(())
    }
}

impl ArtifactStore for MemoryArtifacts {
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
        expect(&self.identity, &artifact)?;
        self.reachable()?;
        let fault = self.state().fault.take();
        if fault == Some(PutFault::BeforeWrite) {
            return Err(ArtifactError::Unreachable("injected write failure".into()));
        }
        let mut bytes = Vec::new();
        let verified = copy_verified(source, &mut bytes, digest, size)
            .map_err(|error| ArtifactError::Unreachable(error.to_string()))?;
        if !verified {
            return Err(ArtifactError::Corrupt);
        }
        let mut state = self.state();
        // Like a content-addressed store, an existing object is not
        // written again.
        if !state.objects.contains_key(digest) {
            let now_ms = state.now_ms;
            state.modified.insert(digest.to_owned(), now_ms);
        }
        state.objects.insert(digest.to_owned(), bytes);
        state.puts += 1;
        if fault == Some(PutFault::AfterWrite) {
            return Err(ArtifactError::Unreachable(
                "injected lost acknowledgement".into(),
            ));
        }
        Ok(artifact)
    }

    fn read(&self, artifact: &ArtifactRef, sink: &mut dyn Write) -> Result<()> {
        let (_, size) = expect(&self.identity, artifact)?;
        self.reachable()?;
        let bytes = {
            let mut state = self.state();
            state.reads += 1;
            state.objects.get(&artifact.digest).cloned()
        };
        let bytes = bytes.ok_or(ArtifactError::Missing)?;
        match copy_verified(&mut bytes.as_slice(), sink, &artifact.digest, size) {
            Ok(true) => Ok(()),
            Ok(false) => Err(ArtifactError::Corrupt),
            Err(error) => Err(ArtifactError::Unreachable(error.to_string())),
        }
    }

    fn list(&self, after: Option<&str>, limit: u32) -> Result<Vec<StoredObject>> {
        let limit = list_bounds(after, limit)?;
        self.reachable()?;
        let state = self.state();
        let mut digests: Vec<&String> = state
            .objects
            .keys()
            .filter(|digest| after.is_none_or(|after| digest.as_str() > after))
            .collect();
        digests.sort_unstable();
        Ok(digests
            .into_iter()
            .take(limit)
            .map(|digest| StoredObject {
                digest: digest.clone(),
                size: state.objects[digest].len() as u64,
                modified_at_ms: state.modified.get(digest).copied().unwrap_or(0),
            })
            .collect())
    }

    fn delete(&self, digest: &str) -> Result<()> {
        digest_hex(digest)?;
        self.reachable()?;
        let mut state = self.state();
        if state.objects.remove(digest).is_some() {
            state.modified.remove(digest);
            state.deletes += 1;
        }
        Ok(())
    }

    fn probe(&self, artifact: &ArtifactRef) -> Result<()> {
        let (_, size) = expect(&self.identity, artifact)?;
        self.reachable()?;
        match self.state().objects.get(&artifact.digest) {
            None => Err(ArtifactError::Missing),
            Some(bytes) if bytes.len() as u64 != size => Err(ArtifactError::Corrupt),
            Some(_) => Ok(()),
        }
    }
}
