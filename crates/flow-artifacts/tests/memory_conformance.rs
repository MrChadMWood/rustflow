//! Publication faults on the in-memory control store, and the store
//! contract of the in-memory and local stores.

use flow_artifacts::conformance::{cases, damage_local, journey, s3_fixture, store_contract};
use flow_artifacts::{ArtifactStore, LocalCas, MemoryArtifacts};
use flow_engine::conformance::{Backend, Harness};
use flow_store_api::InputFault;
use flow_store_api::memory::MemoryStore;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

struct Memory(MemoryStore);

impl Backend for Memory {
    type Store = MemoryStore;

    fn connect(&mut self) -> MemoryStore {
        self.0.clone()
    }
}

fn harness() -> Harness<Memory> {
    Harness::new(Memory(MemoryStore::initialize("deployment")))
}

struct Scratch(PathBuf);

impl Scratch {
    fn new(label: &str) -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let path = std::env::temp_dir().join(format!(
            "flow-artifacts-{label}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
}

#[test]
fn memory_store_passes_every_publication_fault_case() {
    let all = cases::<Memory>();
    assert_eq!(all.len(), 6);
    for (name, case) in all {
        eprintln!("artifact case: {name}");
        case(&mut harness());
    }
}

#[test]
fn memory_artifacts_keep_the_store_contract() {
    let scratch = Scratch::new("memory");
    let store = MemoryArtifacts::new("store-a");
    let damage = store.clone();
    store_contract(&store, &scratch.0, &mut |artifact, fault| match fault {
        InputFault::Missing | InputFault::Expired => assert!(damage.remove(&artifact.digest)),
        InputFault::Corrupt => assert!(damage.corrupt(&artifact.digest)),
    });
}

#[test]
fn local_store_keeps_the_store_contract_and_survives_reopening() {
    let scratch = Scratch::new("local");
    let root = scratch.0.join("store");
    let store = LocalCas::open(&root).unwrap();
    store_contract(&store, &scratch.0, &mut damage_local(&store));
    // Another process on the same directory is the same store.
    let again = LocalCas::open(&root).unwrap();
    assert_eq!(again.identity(), store.identity());
    let artifact = store.put_bytes(b"shared").unwrap();
    assert_eq!(again.get(&artifact).unwrap(), b"shared");
    // Another directory is another store, whatever it holds.
    let other = LocalCas::open(&scratch.0.join("other")).unwrap();
    assert_ne!(other.identity(), store.identity());
    other.put_bytes(b"shared").unwrap();
    assert_eq!(
        other.get(&artifact),
        Err(flow_artifacts::ArtifactError::WrongStore)
    );
    // Nothing is left in progress, and a stale partial file is never read.
    let tmp = root.join("tmp");
    assert_eq!(std::fs::read_dir(&tmp).unwrap().count(), 0);
    std::fs::write(tmp.join("crashed-writer"), b"half a val").unwrap();
    let absent = flow_artifacts::ArtifactRef {
        digest: flow_model::identity::blob_digest(b"half a value"),
        size: 12,
        ..artifact
    };
    assert_eq!(
        LocalCas::open(&root).unwrap().get(&absent),
        Err(flow_artifacts::ArtifactError::Missing)
    );
}

#[test]
fn concurrent_first_openers_agree_on_one_identity() {
    let scratch = Scratch::new("identity");
    let root = scratch.0.join("store");
    let opened: Vec<_> = (0..8)
        .map(|_| {
            let root = root.clone();
            std::thread::spawn(move || LocalCas::open(&root).unwrap().identity().to_owned())
        })
        .collect();
    let identities: Vec<_> = opened.into_iter().map(|t| t.join().unwrap()).collect();
    assert!(
        identities.iter().all(|id| *id == identities[0]),
        "{identities:?}"
    );
}

#[test]
fn concurrent_writers_of_one_digest_agree() {
    let scratch = Scratch::new("writers");
    let store = Arc::new(LocalCas::open(&scratch.0.join("store")).unwrap());
    let value: Vec<u8> = (0..300_000u32).map(|i| (i % 253) as u8).collect();
    let writers: Vec<_> = (0..8)
        .map(|_| {
            let (store, value) = (store.clone(), value.clone());
            std::thread::spawn(move || store.put_bytes(&value).unwrap())
        })
        .collect();
    let artifacts: Vec<_> = writers.into_iter().map(|t| t.join().unwrap()).collect();
    assert!(artifacts.iter().all(|a| *a == artifacts[0]));
    assert_eq!(store.get(&artifacts[0]).unwrap(), value);
}

#[test]
fn memory_control_store_runs_the_journey_on_a_local_store() {
    let scratch = Scratch::new("journey");
    let store = LocalCas::open(&scratch.0.join("store")).unwrap();
    let mut damage = damage_local(&store);
    journey(&mut harness(), Arc::new(store), &mut damage);
}

/// The same store contract and journey on an S3 bucket: `RUSTFLOW_TEST_S3`
/// names a store configuration.
#[test]
#[ignore = "requires an S3-compatible endpoint"]
fn s3_store_keeps_the_store_contract_and_runs_the_journey() {
    let config = std::env::var_os("RUSTFLOW_TEST_S3");
    let store = Arc::new(s3_fixture(config.clone()).expect("RUSTFLOW_TEST_S3 is required"));
    let scratch = Scratch::new("s3");
    let damaged = store.clone();
    store_contract(&*store, &scratch.0, &mut |artifact, fault| {
        damaged.damage(artifact, fault)
    });
    // Another handle on the same bucket and prefix is the same store.
    let artifact = store.put_bytes(b"shared between processes").unwrap();
    let other = s3_fixture(config).unwrap();
    assert_ne!(other.identity(), store.identity(), "another prefix");
    assert_eq!(
        other.get(&artifact),
        Err(flow_artifacts::ArtifactError::WrongStore)
    );
    let damaged = store.clone();
    journey(&mut harness(), store, &mut |artifact, fault| {
        damaged.damage(artifact, fault)
    });
}

/// Named objects placed once on an S3 bucket (lineage and history
/// destinations): `RUSTFLOW_TEST_S3` names a store configuration.
#[test]
#[ignore = "requires an S3-compatible endpoint"]
fn s3_named_objects_are_placed_once_and_never_replaced() {
    use flow_artifacts::Placement;
    let store =
        s3_fixture(std::env::var_os("RUSTFLOW_TEST_S3")).expect("RUSTFLOW_TEST_S3 is required");
    let named = store
        .located(store.bucket(), &format!("named-{}", std::process::id()))
        .unwrap();
    assert_eq!(named.get_named("runs-a.json", 64), Ok(None));
    assert_eq!(
        named.put_once("runs-a.json", b"first"),
        Ok(Placement::Written)
    );
    assert_eq!(
        named.put_once("runs-a.json", b"first"),
        Ok(Placement::Present)
    );
    assert_eq!(
        named.put_once("runs-a.json", b"other"),
        Ok(Placement::Diverged)
    );
    assert_eq!(
        named.get_named("runs-a.json", 64),
        Ok(Some(b"first".to_vec()))
    );
    assert_eq!(
        named.get_named("runs-a.json", 2),
        Err(flow_artifacts::ArtifactError::Corrupt)
    );
    // Concurrent writers of one name: exactly one places it.
    let placed: Vec<_> = std::thread::scope(|scope| {
        let writers: Vec<_> = (0..4)
            .map(|_| scope.spawn(|| named.put_once("segments/b.ndjson", b"same")))
            .collect();
        writers
            .into_iter()
            .map(|w| w.join().unwrap().unwrap())
            .collect()
    });
    assert!(
        placed
            .iter()
            .all(|p| matches!(p, Placement::Written | Placement::Present))
    );
    assert_eq!(
        placed.iter().filter(|p| **p == Placement::Written).count(),
        1
    );
    assert_eq!(
        named.get_named("segments/b.ndjson", 64),
        Ok(Some(b"same".to_vec()))
    );
}
