//! Publication ordering under faults, on every backend and every store.
//!
//! [`cases`] run on any control-store backend with the fault-injecting
//! [`MemoryArtifacts`]; [`journey`] and [`store_contract`] take any
//! [`ArtifactStore`], so the same assertions run on the local
//! content-addressed directory and on an S3 bucket with every backend.
//!
//! The invariant every case ends on ([`assert_published`]): each external
//! `output` row of an accepted commit names bytes that verify in its store,
//! and bytes no row names are never returned as an output.

use crate::{
    ArtifactError, ArtifactRef, ArtifactStore, LocalCas, MemoryArtifacts, PutFault, Stores,
    fetch_cached, input_report, place,
};
use flow_engine::conformance::{Backend, Case, Harness};
use flow_engine::{
    Admission, EdgeSpec, Engine, Envelope, Error, Output, PlanSpec, RunRequest, Selector,
    SlotContract, Status, Submitted, TaskSpec, Verdict, Wait,
};
use flow_model::identity::blob_digest;
use flow_model::native_task::{InvocationId, LossPolicy, Recovery, Rejection};
use flow_store_api::testkit::CommitFault;
use flow_store_api::{EdgeKind, InputFault, InvocationState, Representation, Store, TriggerRule};
use std::io::Read;
use std::path::Path;
use std::sync::Arc;

const LEASE: u32 = 60_000;
/// Small enough that the test values below are external.
const INLINE: usize = 8;
const LARGE: &[u8] = b"a value well above the inline threshold";

pub fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "a_crash_between_the_byte_write_and_the_commit_leaves_only_an_orphan",
            crash_before_commit,
        ),
        (
            "a_lost_commit_is_replayed_without_encoding_or_writing_again",
            lost_commit,
        ),
        (
            "a_lost_acknowledgement_is_resolved_without_writing_again",
            lost_acknowledgement,
        ),
        (
            "a_failed_or_unacknowledged_write_never_reaches_a_commit",
            failed_write,
        ),
        (
            "bytes_lost_or_damaged_after_the_commit_are_recorded_then_restored",
            lost_after_commit,
        ),
        (
            "an_unreachable_store_is_not_recorded_as_a_fault",
            outage_is_not_a_fault,
        ),
    ]
}

fn codec() -> String {
    blob_digest(b"codec")
}

fn task(name: &str, input: Option<&str>) -> TaskSpec {
    TaskSpec {
        task: name.into(),
        definition: blob_digest(name.as_bytes()),
        inputs: blob_digest(b"pinned-input"),
        outputs: vec![SlotContract {
            slot: "return".into(),
            codec_contract: codec(),
            required: true,
            keyed: false,
        }],
        loss_policy: LossPolicy::RetrySafe,
        queue: flow_engine::plan::DEFAULT_QUEUE.into(),
        trigger_rule: TriggerRule::AllSuccess,
        retry: None,
        deadline_at_ms: None,
        attempt_timeout_ms: None,
        after: input
            .map(|predecessor| EdgeSpec {
                predecessor: predecessor.into(),
                kind: EdgeKind::Data,
                slot: Some("return".into()),
                parameter: Some("x".into()),
                optional: false,
                binding: 0,
            })
            .into_iter()
            .collect(),
        writes: Vec::new(),
        once: false,
        checkpoint: None,
    }
}

/// `consumer` reads the `return` value of `producer`.
fn submit<S: Store>(e: &mut Engine<S>) -> Submitted {
    let plan = PlanSpec::new(vec![
        task("consumer", Some("producer")),
        task("producer", None),
    ]);
    e.submit(
        &plan,
        &RunRequest {
            run: Some("one-run".into()),
            parameters: blob_digest(b"parameters"),
            deadline_at_ms: None,
            max_running: None,
            context: None,
        },
    )
    .unwrap()
}

fn id(run: &Submitted, task: &str) -> InvocationId {
    InvocationId {
        run: run.run.clone(),
        revision: run.revision.clone(),
        task: task.into(),
    }
}

fn worker<S: Store>(e: &mut Engine<S>, name: &str, stores: &Stores) -> String {
    e.register_worker_with(name, "host", &stores.capability("{}").unwrap())
        .unwrap()
}

fn admit<S: Store>(e: &mut Engine<S>, worker: &str, id: &InvocationId) -> Admission {
    e.claim(worker, &Selector::only(id), LEASE)
        .unwrap()
        .unwrap_or_else(|| panic!("{} must be admitted", id.task))
}

/// What a worker does with an encoded value: place it, then build the
/// envelope it retains until the completion is decided.
fn envelope(
    admission: &Admission,
    commit: &str,
    store: &dyn ArtifactStore,
    value: &[u8],
) -> Result<Envelope, ArtifactError> {
    Ok(Envelope {
        fence: admission.fence.clone(),
        commit: commit.into(),
        status: Status::Succeeded,
        outputs: vec![place(
            Some(store),
            INLINE,
            "return",
            &codec(),
            value.to_vec(),
        )?],
        report: Vec::new(),
        checks: Vec::new(),
        evaluation: None,
        empty: Vec::new(),
        paced: Vec::new(),
        capture: None,
        consumption: None,
        expanded: None,
    })
}

/// The invariant: every external row of each accepted commit names bytes
/// that verify, and a commit that was not accepted has no rows at all.
pub fn assert_published<S: Store>(e: &mut Engine<S>, stores: &Stores, commits: &[&str]) {
    for commit in commits {
        let rows = e.outputs(commit).unwrap();
        if e.lookup(commit).unwrap().is_none() {
            assert!(rows.is_empty(), "{commit}: rows without an acceptance");
            continue;
        }
        for row in rows {
            if let Some(artifact) = row.artifact() {
                let store = stores
                    .by_identity(&artifact.store)
                    .unwrap_or_else(|| panic!("{commit}: unknown store {}", artifact.store));
                store.verify(&artifact).unwrap_or_else(|error| {
                    panic!("{commit}/{}: committed bytes: {error}", row.slot)
                });
            }
        }
    }
}

fn crash_before_commit<B: Backend>(h: &mut Harness<B>) {
    let store = MemoryArtifacts::new("store-a");
    let stores = Stores::one(Arc::new(store.clone()));
    let mut e = h.engine();
    let run = submit(&mut e);
    let (producer, consumer) = (id(&run, "producer"), id(&run, "consumer"));
    let first = worker(&mut e, "first", &stores);
    let admitted = admit(&mut e, &first, &producer);
    // The bytes are durable; the process dies before it completes.
    let lost = envelope(&admitted, "lost", &store, LARGE).unwrap();
    let orphan = blob_digest(LARGE);
    assert!(store.contains(&orphan));
    drop(e);

    let mut e = h.engine();
    // Nothing committed names the bytes: they are not an output of anything.
    assert_eq!(e.lookup("lost").unwrap(), None);
    assert!(e.outputs("lost").unwrap().is_empty());
    assert!(e.output_heads("lost").unwrap().is_empty());
    assert_eq!(
        e.explain(&producer, &first)
            .unwrap()
            .unwrap()
            .invocation
            .state,
        InvocationState::Running
    );
    let second = worker(&mut e, "second", &stores);
    assert!(
        e.claim(&second, &Selector::only(&consumer), LEASE)
            .unwrap()
            .is_none(),
        "an orphan satisfies no consumer"
    );
    assert_published(&mut e, &stores, &["lost"]);

    // The attempt is lost. Its late completion is refused even though its
    // bytes are present; the orphan still publishes nothing.
    h.controls.advance(i64::from(LEASE) + 1);
    assert_eq!(e.recover_expired(&producer).unwrap(), Recovery::Ready);
    assert!(matches!(
        e.complete(&lost),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert_eq!(e.lookup("lost").unwrap(), None);
    assert!(e.outputs("lost").unwrap().is_empty());

    // A new attempt produces a different value. Only it is published; the
    // orphan stays unreferenced.
    let again = admit(&mut e, &second, &producer);
    let other: &[u8] = b"the second attempt returned another value";
    let accepted = envelope(&again, "kept", &store, other).unwrap();
    e.complete(&accepted).unwrap();
    let rows = e.outputs("kept").unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].digest, blob_digest(other));
    assert_ne!(rows[0].digest, orphan);
    assert_eq!(store.digests().len(), 2, "the orphan is garbage, not data");
    let admitted = admit(&mut e, &second, &consumer);
    assert_eq!(admitted.inputs[0].evidence.as_ref().unwrap().commit, "kept");
    assert_eq!(stores.value(&rows[0]).unwrap(), other);
    assert_published(&mut e, &stores, &["lost", "kept"]);
}

fn lost_commit<B: Backend>(h: &mut Harness<B>) {
    let store = MemoryArtifacts::new("store-a");
    let stores = Stores::one(Arc::new(store.clone()));
    let mut e = h.engine();
    let run = submit(&mut e);
    let producer = id(&run, "producer");
    let name = worker(&mut e, "worker", &stores);
    let admitted = admit(&mut e, &name, &producer);
    let retained = envelope(&admitted, "p", &store, LARGE).unwrap();
    assert_eq!(store.puts(), 1);

    h.controls.fail_next_commit(CommitFault::CommitLost);
    assert!(matches!(e.complete(&retained), Err(Error::CommitUnknown)));
    // The transaction did not commit: the durable bytes are an orphan.
    assert_eq!(e.lookup("p").unwrap(), None);
    assert!(e.outputs("p").unwrap().is_empty());
    assert_published(&mut e, &stores, &["p"]);
    assert!(
        e.claim(&name, &Selector::only(&id(&run, "consumer")), LEASE)
            .unwrap()
            .is_none()
    );

    // The retained envelope is completed again as it is: no encode, no write.
    let receipt = e.complete(&retained).unwrap();
    assert_eq!(store.puts(), 1);
    assert_eq!(e.complete(&retained).unwrap(), receipt);
    let rows = e.outputs("p").unwrap();
    assert_eq!(rows[0].representation, Representation::External);
    assert_eq!(
        rows[0].artifact(),
        Some(ArtifactRef {
            store: "store-a".into(),
            digest: blob_digest(LARGE),
            size: LARGE.len() as i64,
        })
    );
    assert_published(&mut e, &stores, &["p"]);
}

fn lost_acknowledgement<B: Backend>(h: &mut Harness<B>) {
    let store = MemoryArtifacts::new("store-a");
    let stores = Stores::one(Arc::new(store.clone()));
    let mut e = h.engine();
    let run = submit(&mut e);
    let name = worker(&mut e, "worker", &stores);
    let admitted = admit(&mut e, &name, &id(&run, "producer"));
    let retained = envelope(&admitted, "p", &store, LARGE).unwrap();

    h.controls
        .fail_next_commit(CommitFault::AcknowledgementLost);
    assert!(matches!(e.complete(&retained), Err(Error::CommitUnknown)));
    drop(e);
    // A restarted worker decides by lookup: the outcome was accepted, and
    // what it names is there.
    let mut e = h.engine();
    let receipt = e.lookup("p").unwrap().expect("the commit happened");
    assert_published(&mut e, &stores, &["p"]);
    assert_eq!(e.complete(&retained).unwrap(), receipt);
    assert_eq!(
        store.puts(),
        1,
        "resolving the unknown commit wrote nothing"
    );
    // The same bytes under another placement are another outcome.
    let mut inline = retained.clone();
    inline.outputs = vec![Output::inline("return", &codec(), *b"small")];
    assert!(matches!(
        e.complete(&inline),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let consumer = admit(&mut e, &name, &id(&run, "consumer"));
    let rows = e
        .outputs(&consumer.inputs[0].evidence.as_ref().unwrap().commit)
        .unwrap();
    assert_eq!(stores.value(&rows[0]).unwrap(), LARGE);
}

fn failed_write<B: Backend>(h: &mut Harness<B>) {
    let store = MemoryArtifacts::new("store-a");
    let stores = Stores::one(Arc::new(store.clone()));
    let mut e = h.engine();
    let run = submit(&mut e);
    let name = worker(&mut e, "worker", &stores);
    let admitted = admit(&mut e, &name, &id(&run, "producer"));

    // The write fails: there is no output, so there is nothing to commit.
    store.fail_next_put(PutFault::BeforeWrite);
    assert!(matches!(
        envelope(&admitted, "p", &store, LARGE),
        Err(ArtifactError::Unreachable(_))
    ));
    assert!(store.digests().is_empty());
    // The write happened but was not acknowledged: still no output. The
    // bytes are an orphan until a write is confirmed.
    store.fail_next_put(PutFault::AfterWrite);
    assert!(matches!(
        envelope(&admitted, "p", &store, LARGE),
        Err(ArtifactError::Unreachable(_))
    ));
    assert!(store.contains(&blob_digest(LARGE)));
    assert_eq!(e.lookup("p").unwrap(), None);
    assert_published(&mut e, &stores, &["p"]);
    // Bytes that are not the digest's never become an object.
    let mut wrong: &[u8] = b"not the declared bytes";
    assert_eq!(
        store.put(&blob_digest(b"declared"), 8, &mut wrong),
        Err(ArtifactError::Corrupt)
    );
    assert!(!store.contains(&blob_digest(b"declared")));

    // Writing again is idempotent, and only then is the outcome completed.
    e.renew(&admitted.fence, LEASE).unwrap();
    let retained = envelope(&admitted, "p", &store, LARGE).unwrap();
    assert_eq!(store.digests(), [blob_digest(LARGE)]);
    e.complete(&retained).unwrap();
    assert_published(&mut e, &stores, &["p"]);
}

fn lost_after_commit<B: Backend>(h: &mut Harness<B>) {
    let store = MemoryArtifacts::new("store-a");
    let damage = store.clone();
    journey(h, Arc::new(store), &mut |artifact, fault| match fault {
        InputFault::Missing | InputFault::Expired => assert!(damage.remove(&artifact.digest)),
        InputFault::Corrupt => assert!(damage.corrupt(&artifact.digest)),
    });
}

/// One run on any backend and any store: a large value is published,
/// consumed, then lost and damaged after its commit, and each fault is
/// recorded, blocks every consumer, and is cleared only by a verified
/// restore. `damage` makes the object of a committed reference missing or
/// corrupt in the store's own medium.
pub fn journey<B: Backend>(
    h: &mut Harness<B>,
    store: Arc<dyn ArtifactStore>,
    damage: &mut dyn FnMut(&ArtifactRef, InputFault),
) {
    let stores = Stores::one(store.clone());
    let mut e = h.engine();
    let run = submit(&mut e);
    let (producer, consumer) = (id(&run, "producer"), id(&run, "consumer"));
    let name = worker(&mut e, "worker", &stores);
    let plain = e.register_worker("no-store", "other-host").unwrap();
    let admitted = admit(&mut e, &name, &producer);
    let retained = envelope(&admitted, "p", &*store, LARGE).unwrap();
    e.complete(&retained).unwrap();
    assert_published(&mut e, &stores, &["p"]);
    let row = e.outputs("p").unwrap().remove(0);
    let artifact = row.artifact().expect("a large value is external");
    assert_eq!(artifact.store, store.identity());
    assert!(row.bytes.is_empty());
    assert_eq!(store.probe(&artifact), Ok(()));
    // A worker that did not register the store is never given the input.
    assert_eq!(
        e.explain(&consumer, &plain).unwrap().unwrap().verdict(),
        &Verdict::Refuse(flow_engine::Refusal::InputUnreachable)
    );

    let mut epoch = 0;
    for fault in [InputFault::Missing, InputFault::Corrupt] {
        epoch += 1;
        let admitted = admit(&mut e, &name, &consumer);
        assert_eq!(admitted.fence.epoch, epoch);
        let commit = &admitted.inputs[0].evidence.as_ref().unwrap().commit;
        let row = e.outputs(commit).unwrap().remove(0);
        damage(&artifact, fault);
        // The worker verifies before any task code sees a byte.
        let error = stores.value(&row).unwrap_err();
        assert_eq!(error.fault(), Some(fault), "{error}");
        if fault == InputFault::Missing {
            assert_eq!(store.probe(&artifact), Err(ArtifactError::Missing));
        }
        let report = input_report("producer", &error).unwrap();
        e.return_unavailable(&admitted.fence, std::slice::from_ref(&report))
            .unwrap();
        let records = e.unavailable_inputs(None, 10).unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(
            (
                records[0].commit.as_str(),
                records[0].fault,
                records[0].reports
            ),
            ("p", fault, epoch)
        );
        // The acceptance stands; the consumer is dispatched to no one.
        assert!(e.lookup("p").unwrap().is_some());
        assert!(matches!(
            e.explain(&consumer, &name).unwrap().unwrap().verdict(),
            Verdict::Wait(Wait::InputUnavailable { .. })
        ));
        assert!(
            e.claim(&name, &Selector::default(), LEASE)
                .unwrap()
                .is_none()
        );

        // Restore: the same bytes are written again, read back and verified,
        // and only then is the record cleared.
        assert_eq!(store.put_bytes(LARGE).unwrap(), artifact);
        store.verify(&artifact).unwrap();
        assert!(e.restore_input("p", "return").unwrap());
        assert_published(&mut e, &stores, &["p"]);
    }
    let admitted = admit(&mut e, &name, &consumer);
    assert_eq!(admitted.fence.epoch, epoch + 1);
    let row = e.outputs("p").unwrap().remove(0);
    assert_eq!(stores.value(&row).unwrap(), LARGE);
    let done = envelope(&admitted, "c", &*store, b"small").unwrap();
    assert_eq!(
        done.outputs[0],
        Output::inline("return", &codec(), *b"small")
    );
    e.complete(&done).unwrap();
    assert_published(&mut e, &stores, &["p", "c"]);
    let summary = e.run_summary(&run.run).unwrap().unwrap();
    assert_eq!(summary.states, [(InvocationState::Succeeded, 2)]);
}

/// Lose or damage an object of a local store the way a disk would.
pub fn damage_local(store: &LocalCas) -> impl FnMut(&ArtifactRef, InputFault) + use<> {
    let store = store.clone();
    move |artifact, fault| {
        let path = store.object_path(&artifact.digest["sha256:".len()..]);
        match fault {
            InputFault::Missing | InputFault::Expired => std::fs::remove_file(path).unwrap(),
            InputFault::Corrupt => {
                let mut bytes = std::fs::read(&path).unwrap();
                bytes[0] ^= 0xff;
                std::fs::write(path, bytes).unwrap();
            }
        }
    }
}

/// The S3 store of a fixture: `config` is the path of a store configuration
/// file (the value of `RUSTFLOW_TEST_S3`). Each call uses its own key prefix
/// in the configured bucket, which is created if absent. `None` when no
/// configuration is named.
#[cfg(target_os = "linux")]
pub fn s3_fixture(config: Option<std::ffi::OsString>) -> Option<crate::S3Store> {
    let raw = std::fs::read(config?).expect("read the S3 fixture configuration");
    let mut config: crate::S3Config =
        serde_json::from_slice(&raw).expect("parse the S3 fixture configuration");
    config.prefix = format!("fixture-{}", crate::random_hex().unwrap());
    let store = crate::S3Store::new(config).expect("a usable S3 fixture configuration");
    store.create_bucket().expect("create the fixture bucket");
    Some(store)
}

fn outage_is_not_a_fault<B: Backend>(h: &mut Harness<B>) {
    let store = MemoryArtifacts::new("store-a");
    let stores = Stores::one(Arc::new(store.clone()));
    let mut e = h.engine();
    let run = submit(&mut e);
    let name = worker(&mut e, "worker", &stores);
    let admitted = admit(&mut e, &name, &id(&run, "producer"));
    e.complete(&envelope(&admitted, "p", &store, LARGE).unwrap())
        .unwrap();
    let admitted = admit(&mut e, &name, &id(&run, "consumer"));
    let row = e.outputs("p").unwrap().remove(0);
    store.set_unreachable(true);
    let error = stores.value(&row).unwrap_err();
    // Nothing is known about the bytes, so nothing is recorded about them.
    assert_eq!(input_report("producer", &error), None);
    assert!(e.unavailable_inputs(None, 10).unwrap().is_empty());
    store.set_unreachable(false);
    assert_eq!(stores.value(&row).unwrap(), LARGE);
    e.complete(&envelope(&admitted, "c", &store, b"ok").unwrap())
        .unwrap();
}

/// What every [`ArtifactStore`] guarantees, for a fresh store. `scratch` is
/// an empty private directory; `damage` is as in [`journey`].
pub fn store_contract(
    store: &dyn ArtifactStore,
    scratch: &Path,
    damage: &mut dyn FnMut(&ArtifactRef, InputFault),
) {
    assert!(flow_model::native_task::valid_key(store.identity()));
    // 1 MiB that is not a multiple of any buffer size.
    let big: Vec<u8> = (0..(1 << 20) + 13).map(|i: u32| (i % 251) as u8).collect();
    for value in [&b""[..], b"x", LARGE, &big] {
        let artifact = store.put_bytes(value).unwrap();
        assert_eq!(
            artifact,
            ArtifactRef {
                store: store.identity().to_owned(),
                digest: blob_digest(value),
                size: value.len() as i64,
            }
        );
        // Idempotent: the same bytes are the same object.
        assert_eq!(store.put_bytes(value).unwrap(), artifact);
        assert_eq!(store.probe(&artifact), Ok(()));
        assert_eq!(store.get(&artifact).unwrap(), value);
        store.verify(&artifact).unwrap();
    }
    let artifact = store.put_bytes(LARGE).unwrap();

    // References are exact: another store, size or digest is not this object.
    let other_store = ArtifactRef {
        store: "elsewhere".into(),
        ..artifact.clone()
    };
    assert_eq!(store.get(&other_store), Err(ArtifactError::WrongStore));
    let other_size = ArtifactRef {
        size: artifact.size - 1,
        ..artifact.clone()
    };
    assert_eq!(store.get(&other_size), Err(ArtifactError::Corrupt));
    assert_eq!(store.probe(&other_size), Err(ArtifactError::Corrupt));
    let absent = ArtifactRef {
        digest: blob_digest(b"never written"),
        ..artifact.clone()
    };
    assert_eq!(store.get(&absent), Err(ArtifactError::Missing));
    assert_eq!(store.probe(&absent), Err(ArtifactError::Missing));
    let malformed = ArtifactRef {
        digest: "sha256:zz".into(),
        ..artifact.clone()
    };
    assert!(matches!(
        store.get(&malformed),
        Err(ArtifactError::Invalid(_))
    ));

    // Bytes that are not the digest's are refused and never become readable.
    let claimed = blob_digest(b"claimed content!");
    let wrong = ArtifactRef {
        digest: claimed.clone(),
        size: 16,
        ..artifact.clone()
    };
    for mut source in [
        &b"another content!"[..],
        b"short",
        b"claimed content! and more",
    ] {
        let refused = store.put(&claimed, 16, &mut source as &mut dyn Read);
        assert_eq!(refused, Err(ArtifactError::Corrupt));
        assert_eq!(store.probe(&wrong), Err(ArtifactError::Missing));
    }

    // A verified local copy for a bundle: fetched once, checked every time.
    let cache = scratch.join("cache");
    let path = fetch_cached(store, &artifact, &cache).unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), LARGE);
    assert_eq!(fetch_cached(store, &artifact, &cache).unwrap(), path);
    std::fs::write(&path, b"tampered").unwrap();
    assert_eq!(fetch_cached(store, &artifact, &cache).unwrap(), path);
    assert_eq!(std::fs::read(&path).unwrap(), LARGE);
    assert_eq!(
        fetch_cached(store, &absent, &cache),
        Err(ArtifactError::Missing)
    );
    assert_eq!(std::fs::read_dir(&cache).unwrap().count(), 1);

    // Loss and damage after the write are told apart, and a rewrite heals.
    damage(&artifact, InputFault::Corrupt);
    assert_eq!(store.get(&artifact), Err(ArtifactError::Corrupt));
    assert_eq!(store.put_bytes(LARGE).unwrap(), artifact);
    assert_eq!(store.get(&artifact).unwrap(), LARGE);
    damage(&artifact, InputFault::Missing);
    assert_eq!(store.get(&artifact), Err(ArtifactError::Missing));
    assert_eq!(store.probe(&artifact), Err(ArtifactError::Missing));
    assert_eq!(store.put_bytes(LARGE).unwrap(), artifact);
    store.verify(&artifact).unwrap();

    list_and_delete(store);
}

/// `list` pages through every object in digest order and `delete` removes
/// exactly one object, idempotently: the orphan sweep's two operations.
fn list_and_delete(store: &dyn ArtifactStore) {
    let mut listed = Vec::new();
    let mut after: Option<String> = None;
    loop {
        let page = store.list(after.as_deref(), 2).unwrap();
        assert!(page.len() <= 2);
        assert!(page.windows(2).all(|w| w[0].digest < w[1].digest));
        if let (Some(after), Some(first)) = (&after, page.first()) {
            assert!(&first.digest > after);
        }
        let Some(last) = page.last() else { break };
        after = Some(last.digest.clone());
        listed.extend(page);
    }
    let values: [&[u8]; 3] = [b"", b"x", LARGE];
    for value in values {
        let object = listed
            .iter()
            .find(|object| object.digest == blob_digest(value))
            .expect("every stored object is listed");
        assert_eq!(object.size, value.len() as u64);
        assert!(object.modified_at_ms > 0);
    }
    let doomed = store.put_bytes(b"swept").unwrap();
    let kept = store.put_bytes(b"x").unwrap();
    store.delete(&doomed.digest).unwrap();
    assert_eq!(store.probe(&doomed), Err(ArtifactError::Missing));
    // Absent already: still success.
    store.delete(&doomed.digest).unwrap();
    assert_eq!(store.probe(&kept), Ok(()));
    assert!(
        store
            .list(None, crate::MAX_LIST)
            .unwrap()
            .iter()
            .all(|object| object.digest != doomed.digest)
    );
    assert!(matches!(
        store.delete("sha256:zz"),
        Err(ArtifactError::Invalid(_))
    ));
    assert!(matches!(
        store.list(Some("nope"), 1),
        Err(ArtifactError::Invalid(_))
    ));
    // A rewrite after a delete is an ordinary put.
    assert_eq!(store.put_bytes(b"swept").unwrap(), doomed);
    store.verify(&doomed).unwrap();
}
