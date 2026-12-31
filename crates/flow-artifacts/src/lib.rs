//! Content-addressed bytes behind one trait.
//!
//! An [`ArtifactStore`] holds immutable byte strings addressed by their
//! SHA-256 digest. It serves every large thing the engine names but does not
//! hold: external output values and source bundles. It knows nothing about
//! runs, tasks or control stores, so any store works with any backend.
//!
//! The publication order is the whole safety argument:
//!
//! 1. the worker encodes a value once;
//! 2. [`place`] keeps it inline or [`ArtifactStore::put`]s it, and `put`
//!    returns only after the bytes are durable and verified;
//! 3. the completion transaction commits the `output` row naming them.
//!
//! A crash or a lost commit after step 2 leaves an *orphan*: bytes no row
//! names. An orphan is never an output; nothing reads a store except through
//! a committed row. The reverse, a committed row naming bytes that were never
//! durable, cannot be produced through this interface. Bytes that disappear
//! *after* the commit are a different, recorded condition: the reader gets
//! [`ArtifactError::Missing`] or [`ArtifactError::Corrupt`] and reports it
//! with `Engine::return_unavailable` (guard 8).

mod local;
mod memory;
#[cfg(unix)]
pub mod private;
#[cfg(target_os = "linux")]
mod s3;

#[cfg(feature = "conformance")]
pub mod conformance;

pub use flow_store_api::ArtifactRef;
pub use local::LocalCas;
pub use memory::{MemoryArtifacts, PutFault};
#[cfg(target_os = "linux")]
pub use s3::{Placement, S3Config, S3Keys, S3Store};

use flow_engine::{InputReport, Output};
use flow_model::identity::BlobHasher;
use flow_model::native_task::valid_digest;
use flow_store_api::{InputFault, OutputRow, Representation};
use std::fmt;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Why a store operation did not succeed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ArtifactError {
    /// The store answered that it holds no object for the digest.
    Missing,
    /// The store returned bytes of another size or digest, or the bytes
    /// handed to `put` are not the bytes the digest names.
    Corrupt,
    /// The reference names another store.
    WrongStore,
    /// The request was malformed or exceeds a limit. Retrying cannot help.
    Invalid(&'static str),
    /// The store refused the configured credentials.
    Denied,
    /// The store could not be reached or did not answer in time. Nothing is
    /// known about the object; for a `put` the write may or may not have
    /// happened, and repeating it is safe.
    Unreachable(String),
}

impl ArtifactError {
    /// The durable fault this error proves about committed bytes, if any.
    /// Only an authoritative answer is a fault: an unreachable store proves
    /// nothing and is retried, never recorded.
    pub fn fault(&self) -> Option<InputFault> {
        match self {
            Self::Missing => Some(InputFault::Missing),
            Self::Corrupt => Some(InputFault::Corrupt),
            _ => None,
        }
    }
}

impl fmt::Display for ArtifactError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Missing => f.write_str("the artifact store holds no object for the digest"),
            Self::Corrupt => f.write_str("the bytes do not match the recorded size and digest"),
            Self::WrongStore => f.write_str("the reference names another artifact store"),
            Self::Invalid(why) => write!(f, "invalid artifact request: {why}"),
            Self::Denied => f.write_str("the artifact store refused the credentials"),
            Self::Unreachable(why) => write!(f, "the artifact store is unreachable: {why}"),
        }
    }
}

impl std::error::Error for ArtifactError {}

pub type Result<T> = std::result::Result<T, ArtifactError>;

/// One object a store holds, as [`ArtifactStore::list`] reports it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredObject {
    pub digest: String,
    pub size: u64,
    /// When the store last wrote the object, in Unix milliseconds on the
    /// store's clock. A `put` of a digest that is already present writes
    /// nothing, so this can be older than the newest `put`: it is a hint
    /// for the orphan grace, never evidence that nothing names the bytes.
    pub modified_at_ms: i64,
}

/// The most objects one [`ArtifactStore::list`] call returns.
pub const MAX_LIST: u32 = 1000;

/// Immutable bytes addressed by content.
///
/// Implementations are safe to share between threads and processes: two
/// writers of the same digest write the same bytes, so `put` needs no
/// coordination and is idempotent.
pub trait ArtifactStore: fmt::Debug + Send + Sync {
    /// The stable identity of this store, a valid key. It is recorded in
    /// every `output` row placed here and registered by every worker that
    /// can read it; two handles have the same identity exactly when they
    /// address the same objects.
    fn identity(&self) -> &str;

    /// Make exactly `size` bytes of `source`, whose SHA-256 is `digest`,
    /// durable. Returns only once a later [`ArtifactStore::read`] of the
    /// returned reference would succeed across a crash of this process and,
    /// for a local store, of the host. Bytes that do not match `digest` and
    /// `size` are refused as [`ArtifactError::Corrupt`] and never become an
    /// object.
    fn put(&self, digest: &str, size: u64, source: &mut dyn Read) -> Result<ArtifactRef>;

    /// Write the object's bytes to `sink` and verify their size and digest.
    /// What `sink` received is the value only if this returns `Ok`.
    fn read(&self, artifact: &ArtifactRef, sink: &mut dyn Write) -> Result<()>;

    /// Whether an object of the recorded size is present, without reading it.
    fn probe(&self, artifact: &ArtifactRef) -> Result<()>;

    /// Up to `limit` (at most [`MAX_LIST`]) objects whose digest is greater
    /// than `after`, ascending by digest. Only objects at the address of a
    /// well-formed digest are listed; anything else under the store's root
    /// or prefix is not an object of this store.
    fn list(&self, after: Option<&str>, limit: u32) -> Result<Vec<StoredObject>>;

    /// Remove the object of `digest`. Removing an absent object succeeds.
    /// Only the orphan sweep calls it, after the control store recorded
    /// that no output names the digest and that the removal is decided
    /// (`artifact_condemned` in state `deleting`); a failed or interrupted
    /// delete is simply repeated.
    fn delete(&self, digest: &str) -> Result<()>;

    /// Store `bytes` under their own digest.
    fn put_bytes(&self, bytes: &[u8]) -> Result<ArtifactRef> {
        let mut source = bytes;
        self.put(
            &flow_model::identity::blob_digest(bytes),
            bytes.len() as u64,
            &mut source,
        )
    }

    /// The verified bytes of an object.
    fn get(&self, artifact: &ArtifactRef) -> Result<Vec<u8>> {
        let mut bytes =
            Vec::with_capacity(usize::try_from(artifact.size).unwrap_or(0).min(1 << 20));
        self.read(artifact, &mut bytes)?;
        Ok(bytes)
    }

    /// Read the whole object back and verify it, keeping nothing.
    fn verify(&self, artifact: &ArtifactRef) -> Result<()> {
        self.read(artifact, &mut io::sink())
    }
}

/// The lower-case hex of a well-formed digest.
/// The digest an object address names, when `hex` is 64 lower-case hex.
pub(crate) fn digest_of(hex: &str) -> Option<String> {
    let digest = format!("sha256:{hex}");
    valid_digest(&digest).then_some(digest)
}

/// Check `after` and `limit` of a `list` call.
pub(crate) fn list_bounds(after: Option<&str>, limit: u32) -> Result<usize> {
    if after.is_some_and(|after| digest_hex(after).is_err()) {
        return Err(ArtifactError::Invalid("the list position is not a digest"));
    }
    if !(1..=MAX_LIST).contains(&limit) {
        return Err(ArtifactError::Invalid("the list limit is out of range"));
    }
    Ok(limit as usize)
}

/// Unix milliseconds of a file time; the epoch for a time before it.
pub(crate) fn unix_ms(time: std::time::SystemTime) -> i64 {
    time.duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| {
            i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX)
        })
}

pub(crate) fn digest_hex(digest: &str) -> Result<&str> {
    if !valid_digest(digest) {
        return Err(ArtifactError::Invalid("the digest is not sha256:<64 hex>"));
    }
    Ok(&digest["sha256:".len()..])
}

/// Check that `artifact` is well formed and names the store `identity`.
pub(crate) fn expect(identity: &str, artifact: &ArtifactRef) -> Result<(String, u64)> {
    let hex = digest_hex(&artifact.digest)?;
    let size =
        u64::try_from(artifact.size).map_err(|_| ArtifactError::Invalid("the size is negative"))?;
    if artifact.store != identity {
        return Err(ArtifactError::WrongStore);
    }
    Ok((hex.to_owned(), size))
}

/// Copy `source` to `sink`, at most `size + 1` bytes, and say whether exactly
/// `size` bytes with digest `digest` went through.
pub(crate) fn copy_verified(
    source: &mut dyn Read,
    sink: &mut dyn Write,
    digest: &str,
    size: u64,
) -> io::Result<bool> {
    let mut hasher = BlobHasher::default();
    let mut buffer = vec![0; 64 * 1024];
    let mut seen = 0u64;
    loop {
        let count = match source.read(&mut buffer) {
            Ok(0) => break,
            Ok(count) => count,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        };
        seen += count as u64;
        if seen > size {
            return Ok(false);
        }
        hasher
            .update(&buffer[..count])
            .map_err(|_| io::Error::other("size overflow"))?;
        sink.write_all(&buffer[..count])?;
    }
    let (actual, _) = hasher.finish();
    Ok(seen == size && actual == digest)
}

/// Sixteen bytes from the operating system, as hex.
pub(crate) fn random_hex() -> io::Result<String> {
    let mut bytes = [0u8; 16];
    std::fs::File::open("/dev/urandom")?.read_exact(&mut bytes)?;
    Ok(flow_model::identity::hex(&bytes))
}

/// Encode once, then place: a value of at most `inline_bytes` stays in its
/// `output` row; a larger one is made durable in `store` first and the
/// output carries only its reference. The returned output is what the
/// envelope holds: a replayed completion sends it again and never encodes or
/// writes the value a second time.
pub fn place(
    store: Option<&dyn ArtifactStore>,
    inline_bytes: usize,
    slot: &str,
    codec_contract: &str,
    bytes: Vec<u8>,
) -> Result<Output> {
    if bytes.len() <= inline_bytes {
        return Ok(Output::inline(slot, codec_contract, bytes));
    }
    let store = store.ok_or(ArtifactError::Invalid(
        "the value exceeds the inline limit and no artifact store is configured",
    ))?;
    Ok(Output::external(
        slot,
        codec_contract,
        store.put_bytes(&bytes)?,
    ))
}

/// The stores one process can read. The first is where it publishes.
#[derive(Debug, Clone, Default)]
pub struct Stores(Vec<Arc<dyn ArtifactStore>>);

impl Stores {
    pub fn new(stores: Vec<Arc<dyn ArtifactStore>>) -> Self {
        Self(stores)
    }

    pub fn one(store: Arc<dyn ArtifactStore>) -> Self {
        Self(vec![store])
    }

    /// The stores a command was configured with: a local content-addressed
    /// directory, an S3 store configuration file, or both. Neither depends
    /// on which control store the deployment uses. With both, values are
    /// published to the bucket, which other hosts can read, and the
    /// directory stays readable.
    pub fn configured(artifact_root: Option<&Path>, object_store: Option<&Path>) -> Result<Self> {
        let mut stores: Vec<Arc<dyn ArtifactStore>> = Vec::new();
        if let Some(config) = object_store {
            #[cfg(target_os = "linux")]
            stores.push(Arc::new(S3Store::from_file(config)?));
            #[cfg(not(target_os = "linux"))]
            {
                let _ = config;
                return Err(ArtifactError::Invalid(
                    "the S3 store is not available on this platform",
                ));
            }
        }
        if let Some(root) = artifact_root {
            stores.push(Arc::new(LocalCas::open(root)?));
        }
        Ok(Self(stores))
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Where this process publishes.
    pub fn publication(&self) -> Option<&dyn ArtifactStore> {
        self.0.first().map(|store| &**store)
    }

    pub fn by_identity(&self, identity: &str) -> Option<&dyn ArtifactStore> {
        self.0
            .iter()
            .find(|store| store.identity() == identity)
            .map(|store| &**store)
    }

    pub fn identities(&self) -> Vec<&str> {
        self.0.iter().map(|store| store.identity()).collect()
    }

    /// `capability` with these stores registered under the key guard 8
    /// reads. `None` when `capability` is not a JSON object.
    pub fn capability(&self, capability: &str) -> Option<String> {
        let mut document: serde_json::Value = serde_json::from_str(capability).ok()?;
        let object = document.as_object_mut()?;
        if !self.is_empty() {
            object.insert(
                flow_engine::CAPABILITY_ARTIFACT_STORES.to_owned(),
                self.identities().into(),
            );
        }
        Some(document.to_string())
    }

    /// The engine's verification of external values (linked-run binding and
    /// restore validation): the whole object is read back from the store it
    /// names. An unregistered or unreachable store verifies nothing, so the
    /// value counts as not intact.
    pub fn check(&self) -> flow_engine::ArtifactCheck {
        let stores = self.clone();
        Arc::new(move |artifact: &ArtifactRef| {
            stores
                .by_identity(&artifact.store)
                .is_some_and(|store| store.verify(artifact).is_ok())
        })
    }

    /// The value an accepted output row names: its inline bytes, or the
    /// verified bytes of its artifact.
    pub fn value(&self, row: &OutputRow) -> Result<Vec<u8>> {
        match (row.representation, row.artifact()) {
            (Representation::Inline, _) => Ok(row.bytes.clone()),
            (Representation::External, Some(artifact)) => self
                .by_identity(&artifact.store)
                .ok_or(ArtifactError::WrongStore)?
                .get(&artifact),
            (Representation::External, None) => {
                Err(ArtifactError::Invalid("an external row names no store"))
            }
        }
    }

    /// The bytes of a committed checkpoint: its inline bytes, or the
    /// verified bytes of its artifact.
    pub fn checkpoint(&self, row: &flow_store_api::CheckpointRow) -> Result<Vec<u8>> {
        match (row.representation, row.artifact()) {
            (Representation::Inline, _) => Ok(row.bytes.clone()),
            (Representation::External, Some(artifact)) => self
                .by_identity(&artifact.store)
                .ok_or(ArtifactError::WrongStore)?
                .get(&artifact),
            (Representation::External, None) => {
                Err(ArtifactError::Invalid("an external row names no store"))
            }
        }
    }
}

/// What a worker reports for a data edge whose bytes it could not use, when
/// the error is an authoritative fault of the committed bytes.
pub fn input_report(predecessor: &str, error: &ArtifactError) -> Option<InputReport> {
    error.fault().map(|fault| InputReport {
        predecessor: predecessor.to_owned(),
        fault,
    })
}

/// A verified local copy of an object under `cache`, fetched at most once
/// per digest. This is how a worker obtains a source bundle: the file at the
/// returned path has exactly the recorded size and digest. A cached file
/// that no longer verifies is replaced.
pub fn fetch_cached(
    store: &dyn ArtifactStore,
    artifact: &ArtifactRef,
    cache: &Path,
) -> Result<PathBuf> {
    let (hex, size) = expect(store.identity(), artifact)?;
    let local = |error: io::Error| ArtifactError::Unreachable(format!("cache: {error}"));
    let path = cache.join(&hex);
    if let Ok(mut file) = std::fs::File::open(&path)
        && copy_verified(&mut file, &mut io::sink(), &artifact.digest, size).map_err(local)?
    {
        return Ok(path);
    }
    std::fs::create_dir_all(cache).map_err(local)?;
    let partial = cache.join(format!(".{hex}.{}", random_hex().map_err(local)?));
    let fetched = (|| {
        let mut file = std::fs::File::create_new(&partial).map_err(local)?;
        store.read(artifact, &mut file)?;
        file.sync_all().map_err(local)?;
        std::fs::rename(&partial, &path).map_err(local)
    })();
    if fetched.is_err() {
        let _ = std::fs::remove_file(&partial);
    }
    fetched.map(|()| path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_value_is_placed_by_size_and_never_written_when_inline() {
        let store = MemoryArtifacts::new("store-a");
        let codec = flow_model::identity::blob_digest(b"codec");
        let small = place(Some(&store), 4, "return", &codec, b"1234".to_vec()).unwrap();
        assert_eq!(small, Output::inline("return", &codec, *b"1234"));
        assert_eq!(store.puts(), 0);
        let large = place(Some(&store), 4, "return", &codec, b"12345".to_vec()).unwrap();
        let artifact = store.put_bytes(b"12345").unwrap();
        assert_eq!(large, Output::external("return", &codec, artifact.clone()));
        assert_eq!(store.get(&artifact).unwrap(), b"12345");
        assert!(matches!(
            place(None, 4, "return", &codec, b"12345".to_vec()),
            Err(ArtifactError::Invalid(_))
        ));
        // A failed write places nothing: there is no output to commit.
        store.fail_next_put(PutFault::BeforeWrite);
        assert!(matches!(
            place(Some(&store), 4, "return", &codec, b"other".to_vec()),
            Err(ArtifactError::Unreachable(_))
        ));
    }

    #[test]
    fn the_engine_check_confirms_only_bytes_a_registered_store_reads_back() {
        let store = MemoryArtifacts::new("store-a");
        let check = Stores::one(Arc::new(store.clone())).check();
        let artifact = store.put_bytes(b"value").unwrap();
        assert!(check(&artifact));
        let mut elsewhere = artifact.clone();
        elsewhere.store = "store-b".into();
        assert!(!check(&elsewhere), "an unregistered store confirms nothing");
        store.set_unreachable(true);
        assert!(!check(&artifact), "an outage confirms nothing");
        store.set_unreachable(false);
        assert!(store.corrupt(&artifact.digest));
        assert!(!check(&artifact));
        assert!(store.remove(&artifact.digest));
        assert!(!check(&artifact));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_directory_and_a_bucket_are_configured_together() {
        use std::os::unix::fs::PermissionsExt;
        let scratch = std::env::temp_dir().join(format!(
            "flow-artifacts-configured-{}-{}",
            std::process::id(),
            random_hex().unwrap()
        ));
        std::fs::create_dir(&scratch).unwrap();
        let config = scratch.join("s3.json");
        std::fs::write(
            &config,
            br#"{"endpoint":"http://127.0.0.1:9","bucket":"objects","access_key_id":"k","secret_access_key":"s"}"#,
        )
        .unwrap();
        let root = scratch.join("objects");
        // A configuration other users can read is used, after a warning.
        std::fs::set_permissions(&config, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert_eq!(
            Stores::configured(Some(&root), Some(&config))
                .unwrap()
                .identities()
                .len(),
            2
        );
        std::fs::set_permissions(&config, std::fs::Permissions::from_mode(0o600)).unwrap();
        let both = Stores::configured(Some(&root), Some(&config)).unwrap();
        let identities = both.identities();
        assert_eq!(identities.len(), 2);
        assert!(identities[0].starts_with("s3-") && identities[1].starts_with("local-"));
        assert_eq!(both.publication().unwrap().identity(), identities[0]);
        let local = Stores::configured(Some(&root), None).unwrap();
        assert_eq!(local.identities(), [identities[1]]);
        assert!(Stores::configured(None, None).unwrap().is_empty());
        std::fs::remove_dir_all(&scratch).unwrap();
    }

    #[test]
    fn stores_register_their_identities_and_resolve_rows() {
        let (a, b) = (
            Arc::new(MemoryArtifacts::new("store-a")),
            Arc::new(MemoryArtifacts::new("store-b")),
        );
        let stores = Stores::new(vec![a.clone(), b.clone()]);
        assert_eq!(stores.publication().unwrap().identity(), "store-a");
        let capability = stores.capability(r#"{"python":"3.14"}"#).unwrap();
        assert_eq!(
            flow_engine::reachable_stores(&capability),
            ["store-a", "store-b"]
        );
        assert_eq!(stores.capability("[]"), None);
        assert_eq!(Stores::default().capability("{}").unwrap(), "{}");

        let codec = flow_model::identity::blob_digest(b"codec");
        let output = Output::external("return", &codec, b.put_bytes(b"value").unwrap());
        assert_eq!(stores.value(&output.row("c")).unwrap(), b"value");
        assert_eq!(
            Stores::one(a).value(&output.row("c")),
            Err(ArtifactError::WrongStore)
        );
        let inline = Output::inline("return", &codec, *b"7").row("c");
        assert_eq!(Stores::default().value(&inline).unwrap(), b"7");
        b.remove(&output.digest());
        let missing = stores.value(&output.row("c")).unwrap_err();
        assert_eq!(
            input_report("producer", &missing).unwrap().fault,
            InputFault::Missing
        );
        assert_eq!(
            input_report("producer", &ArtifactError::Unreachable("down".into())),
            None
        );
    }
}
