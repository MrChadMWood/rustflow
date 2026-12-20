//! An in-process store for tests, with the faults a real store can show.

use crate::{ArtifactError, ArtifactRef, ArtifactStore, Result, copy_verified, expect};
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
            state: Arc::default(),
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
