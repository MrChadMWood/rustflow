//! Registration birth authentication retains its independent receipt proof.
use super::*;
use std::{cell::Cell, path::PathBuf, time::Instant};

pub(super) enum Phase {
    Hash,
    Parse,
    Canonical,
}

thread_local! {
    static COUNTS: Cell<Option<[usize; 3]>> = const { Cell::new(None) };
}

struct Observation;

impl Observation {
    fn arm() -> Self {
        COUNTS.with(|counts| {
            assert!(counts.get().is_none());
            counts.set(Some([0; 3]));
        });
        Self
    }

    fn reset(&self) {
        COUNTS.with(|counts| counts.set(Some([0; 3])));
    }
    fn counts(&self) -> [usize; 3] {
        COUNTS.with(|counts| counts.get().unwrap())
    }
}

impl Drop for Observation {
    fn drop(&mut self) {
        COUNTS.with(Cell::take);
    }
}

pub(super) fn mark(phase: Phase) {
    COUNTS.with(|counts| {
        if let Some(mut value) = counts.get() {
            value[phase as usize] += 1;
            counts.set(Some(value));
        }
    });
}

fn fixture() -> (OperationalProfile, PathBuf) {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target")
        .canonicalize()
        .unwrap()
        .join(format!(
            "context-birth-phases-{}",
            event_id("command").unwrap()
        ));
    initialize(&root, &event_id("command").unwrap(), &p).unwrap();
    (p, root)
}

fn register(store: &mut Store<'_>, path: &str) -> (Value, i64) {
    let p = store.profile;
    let record = flow_model::asset::AssetPayload::parse(
        "asset_key",
        &object!({"namespace":"birth","path":[path]}),
        p.limits,
    )
    .unwrap()
    .record(p.limits)
    .unwrap();
    let receipt = store
        .register_asset_record(&store.stamp(), &event_id("command").unwrap(), &record)
        .unwrap();
    let sequence = receipt["committed_sequence"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    (record, sequence)
}

#[test]
fn warm_content_new_cut_birth_fact_rechecks_deadline_after_each_native_phase() {
    let (p, root) = fixture();
    let mut store = Store::open(&root, &p).unwrap();
    let (record, birth) = register(&mut store, "first");
    let (_, cut) = register(&mut store, "later");
    assert!(cut > birth);
    let c = &store.connection;
    let owner = store.stamp();
    let id = record["record_id"].as_str().unwrap();
    let header = state(c).unwrap();
    let writes = c.total_changes();
    let observation = Observation::arm();
    for phases in [1, 2, 3] {
        let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
        assert_eq!(
            &*read(c, &p, &owner, birth, id, Kind::Asset("asset_key")).unwrap(),
            &record
        );
        assert_eq!(observation.counts(), [1, 1, 1]);
        observation.reset();
        // A new context key must reauthenticate birth/receipt at the new cut,
        // while the immutable content key remains cached in this operation.
        read_operation::expire_after_native_phase(c, phases);
        let result = read(c, &p, &owner, cut, id, Kind::Asset("asset_key"));
        let seen = observation.counts();
        eprintln!(
            "context_birth_expiry phase={phases} reached_hash_parse_canonical={seen:?} warm_content_new_cut=true"
        );
        assert_eq!(operation.finish(c, result), Err(Error("ARTIFACT_DEADLINE")));
        assert_eq!(
            seen,
            [1, usize::from(phases >= 2), usize::from(phases >= 3)]
        );
        assert_eq!(c.total_changes(), writes);
        assert_eq!(state(c).unwrap(), header);
        observation.reset();
        let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
        let loaded = read(c, &p, &owner, cut, id, Kind::Asset("asset_key")).unwrap();
        assert_eq!(&*loaded, &record);
        operation.finish(c, Ok(())).unwrap();
        assert_eq!(observation.counts(), [1, 1, 1]);
        observation.reset();
    }
    assert_eq!(c.total_changes(), writes);
    assert_eq!(state(c).unwrap(), header);
}

#[test]
fn birth_fact_digest_and_canonical_faults_reach_named_phase_before_receipt() {
    let (p, root) = fixture();
    let mut store = Store::open(&root, &p).unwrap();
    let (record, sequence) = register(&mut store, "fault");
    let c = &store.connection;
    let owner = store.stamp();
    let original: (Vec<u8>, String) = c
        .query_row(
            "SELECT canonical_body,body_digest FROM facts WHERE sequence=?1",
            [sequence],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    let observation = Observation::arm();
    for (mode, bytes, digest, expected) in [
        (
            "stale_digest_malformed_json",
            b"{".to_vec(),
            original.1.clone(),
            [1, 0, 0],
        ),
        (
            "rehashed_malformed_json",
            b"{".to_vec(),
            identity::blob_digest(b"{"),
            [1, 1, 0],
        ),
        (
            "rehashed_noncanonical_json",
            [b" ".as_slice(), &original.0].concat(),
            identity::blob_digest(&[b" ".as_slice(), &original.0].concat()),
            [1, 1, 1],
        ),
    ] {
        c.execute(
            "UPDATE facts SET canonical_body=?2,body_digest=?3 WHERE sequence=?1",
            params![sequence, bytes, digest],
        )
        .unwrap();
        let writes = c.total_changes();
        let header = state(c).unwrap();
        observation.reset();
        let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
        let result = read(
            c,
            &p,
            &owner,
            sequence,
            record["record_id"].as_str().unwrap(),
            Kind::Asset("asset_key"),
        );
        assert_eq!(operation.finish(c, result), Err(Error("CORRUPT_STORE")));
        assert_eq!(observation.counts(), expected, "{mode}");
        assert_eq!(c.total_changes(), writes);
        assert_eq!(state(c).unwrap(), header);
        c.execute(
            "UPDATE facts SET canonical_body=?2,body_digest=?3 WHERE sequence=?1",
            params![sequence, original.0, original.1],
        )
        .unwrap();
        let repaired_writes = c.total_changes();
        observation.reset();
        let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
        let loaded = read(
            c,
            &p,
            &owner,
            sequence,
            record["record_id"].as_str().unwrap(),
            Kind::Asset("asset_key"),
        )
        .unwrap();
        assert_eq!(&*loaded, &record);
        operation.finish(c, Ok(())).unwrap();
        assert_eq!(observation.counts(), [1, 1, 1]);
        assert_eq!(c.total_changes(), repaired_writes);
        assert_eq!(state(c).unwrap(), header);
    }
}
