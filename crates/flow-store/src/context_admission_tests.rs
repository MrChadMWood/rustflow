//! Cold asset authentication admission is independent of caller access order.
use super::*;
use std::{path::PathBuf, time::Instant};

fn fixture(domain: &str) -> (OperationalProfile, PathBuf, Value, i64, i64) {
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
            "context-admission-{}",
            event_id("command").unwrap()
        ));
    initialize(&root, &event_id("command").unwrap(), &p).unwrap();
    let mut store = Store::open(&root, &p).unwrap();
    let payload = match domain {
        "asset_key" => object!({"namespace":"admission","path":["record"]}),
        "partition_space" => object!({"axes":["tenant"],"members":[
            {"tenant":{"tag":"text","value":"a"}},
            {"tenant":{"tag":"text","value":"b"}}
        ]}),
        _ => unreachable!(),
    };
    let record = flow_model::asset::AssetPayload::parse(domain, &payload, p.limits)
        .unwrap()
        .record(p.limits)
        .unwrap();
    let receipt = store
        .register_asset_record(&store.stamp(), &event_id("command").unwrap(), &record)
        .unwrap();
    let birth = receipt["committed_sequence"]
        .as_str()
        .unwrap()
        .parse::<i64>()
        .unwrap();
    let unrelated = flow_model::asset::AssetPayload::parse(
        "asset_key",
        &object!({"namespace":"other","path":["record"]}),
        p.limits,
    )
    .unwrap()
    .record(p.limits)
    .unwrap();
    let receipt = store
        .register_asset_record(&store.stamp(), &event_id("command").unwrap(), &unrelated)
        .unwrap();
    let cut = receipt["committed_sequence"]
        .as_str()
        .unwrap()
        .parse::<i64>()
        .unwrap();
    drop(store);
    (p, root, record, birth, cut)
}

fn arm() {
    COLD_ASSET_ADMISSION.with(|probe| probe.set(Some((0, 0))));
    EXPORTED_CONTENT_BODIES.with(std::cell::Cell::take);
}

fn admission() -> Option<(usize, usize)> {
    COLD_ASSET_ADMISSION
        .with(std::cell::Cell::take)
        .filter(|(_, work)| *work != 0)
}

fn exports() -> usize {
    EXPORTED_CONTENT_BODIES.with(std::cell::Cell::take)
}

fn load(
    reader: &Snapshot<'_>,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    record: &Value,
    domain: &'static str,
    view: bool,
) -> Result<read_operation::ReadValue, Error> {
    let id = record["record_id"].as_str().unwrap();
    if view {
        read_asset_view(&reader.connection, p, owner, cut, id, domain)
    } else {
        read(&reader.connection, p, owner, cut, id, Kind::Asset(domain))
    }
}

#[test]
fn cold_asset_admission_is_order_independent_and_precedes_export_at_short_and_zero_work() {
    for domain in ["asset_key", "partition_space"] {
        let (p, root, record, _, cut) = fixture(domain);
        let reader = Snapshot::open(&root, &p).unwrap();
        let c = &reader.connection;
        let owner = stamp(c).unwrap();
        let header = state(c).unwrap();
        let writes = c.total_changes();
        let expected_charge = canonical(&record["payload"], &p).unwrap().len() * 4 + 256;
        let mut previous_cost = None;
        for view in [false, true] {
            let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
            let budget = read_operation::remaining_work(c);
            arm();
            let first = load(&reader, &p, &owner, cut, &record, domain, view).unwrap();
            assert_eq!(&*first, &record);
            let cold_work = budget - read_operation::remaining_work(c);
            let (before_reservation, charge) = admission().expect("cold admission reached");
            assert_eq!(charge, expected_charge);
            assert_eq!(exports(), 1);
            let preflight = budget - before_reservation;
            if let Some(previous) = previous_cost {
                assert_eq!(cold_work, previous);
            }
            previous_cost = Some(cold_work);
            arm();
            let before_second = read_operation::remaining_work(c);
            let second = load(&reader, &p, &owner, cut, &record, domain, !view).unwrap();
            assert_eq!(&*second, &record);
            assert_eq!(before_second - read_operation::remaining_work(c), 1);
            assert_eq!(admission(), None);
            assert_eq!(exports(), 0);
            operation.finish(c, Ok(())).unwrap();
            for available in [cold_work, cold_work - 1, 0] {
                let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
                let budget = read_operation::remaining_work(c);
                read_operation::step(c, budget - available).unwrap();
                let result = load(&reader, &p, &owner, cut, &record, domain, view).map(|_| ());
                assert_eq!(
                    operation.finish(c, result),
                    if available == cold_work {
                        Ok(())
                    } else {
                        Err(Error("RESOURCE_LIMIT"))
                    }
                );
            }
            // These budgets satisfy the metadata/cache preflight and reach the
            // named reservation, rather than failing at an earlier SQL gate.
            for remaining in [charge - 1, 0] {
                let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
                let budget = read_operation::remaining_work(c);
                read_operation::step(c, budget - preflight - remaining).unwrap();
                arm();
                let result = load(&reader, &p, &owner, cut, &record, domain, view).map(|_| ());
                assert_eq!(operation.finish(c, result), Err(Error("RESOURCE_LIMIT")));
                assert_eq!(admission(), Some((remaining, charge)));
                assert_eq!(exports(), 0);
            }
            assert_eq!(c.total_changes(), writes);
            assert_eq!(state(c).unwrap(), header);
            eprintln!(
                "cold_asset_admission domain={domain} view={view} cold_work={cold_work} preflight={preflight} charge={charge} warm_other_mode=1"
            );
        }
    }
}

#[test]
fn admitted_content_reuse_across_cuts_keeps_provenance_and_avoids_second_cold_charge() {
    let (p, root, record, birth, cut) = fixture("asset_key");
    let reader = Snapshot::open(&root, &p).unwrap();
    let c = &reader.connection;
    let owner = stamp(c).unwrap();
    let header = state(c).unwrap();
    let writes = c.total_changes();
    for view in [false, true] {
        let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
        arm();
        let first = load(&reader, &p, &owner, birth, &record, "asset_key", view).unwrap();
        assert_eq!(&*first, &record);
        assert!(admission().is_some());
        assert_eq!(exports(), 1);
        arm();
        let later = load(&reader, &p, &owner, cut, &record, "asset_key", !view).unwrap();
        assert_eq!(&*later, &record);
        assert_eq!(admission(), None);
        assert_eq!(exports(), 0);
        let result = load(&reader, &p, &owner, birth - 1, &record, "asset_key", view).map(|_| ());
        assert_eq!(result, Err(Error("CONTEXT_NOT_AT_CUT")));
        operation.finish(c, Ok(())).unwrap();
        assert_eq!(c.total_changes(), writes);
        assert_eq!(state(c).unwrap(), header);
    }
}

#[test]
fn environment_document_admission_precedes_export_and_restores_native_provenance() {
    let (p, root, _, _, _) = fixture("asset_key");
    let mut store = Store::open(&root, &p).unwrap();
    let payload = object!({
        "interpreter_identity": identity::content_id("fingerprint", &object!({"fixture":"metadata only"}), p.limits).unwrap(),
        "interpreter_digest": identity::blob_digest(b"declared interpreter"),
        "abi":"fixture-abi", "platform_profile_id":p.profile_id,
        "dependency_files":[], "editable_source_ids":[], "relevant_context_fields":[],
        "preparation":{"tag":"map","entries":{}}, "closure_status":"OPAQUE_NONCACHEABLE"
    });
    let id = identity::content_id("environment", &payload, p.limits).unwrap();
    let record = owned_content_record("environment", &id, payload);
    store
        .register_environment(&store.stamp(), &event_id("command").unwrap(), &record)
        .unwrap();
    let owner = store.stamp();
    let cut: i64 = store
        .connection
        .query_row("SELECT last_sequence FROM workspace_header", [], |row| {
            row.get(0)
        })
        .unwrap();
    let bytes = canonical(&record["payload"], &p).unwrap();
    let writes = store.connection.total_changes();
    let header = state(&store.connection).unwrap();
    // Keep the real native connection and authentic bytes/fact/receipt joins.
    // A smaller per-call document allowance isolates the SQL length guard from
    // SQLite's separately configured row ceiling. No on-disk profile is changed.
    let mut bounded = p.clone();
    bounded.limits.bytes = bytes.len() - 1;
    arm();
    let operation =
        read_operation::Operation::begin(&store.connection, &bounded, Instant::now()).unwrap();
    let result = read(
        &store.connection,
        &bounded,
        &owner,
        cut,
        &id,
        Kind::Environment,
    )
    .map(|_| ());
    assert_eq!(
        operation.finish(&store.connection, result),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(
        exports(),
        0,
        "document refusal must precede Rust body export"
    );
    assert_eq!(store.connection.total_changes(), writes);
    assert_eq!(state(&store.connection).unwrap(), header);
    let result = store
        .resolve_environment(
            &id,
            record["payload"]["interpreter_identity"].as_str().unwrap(),
            record["payload"]["interpreter_digest"].as_str().unwrap(),
            "fixture-abi",
        )
        .unwrap();
    assert_eq!(result, record);
    assert_eq!(store.connection.total_changes(), writes);
    assert_eq!(state(&store.connection).unwrap(), header);
    eprintln!(
        "environment native_payload_bytes={} short_document_cap={} exports_on_refusal=0 restored_exact=true writes_unchanged=true",
        bytes.len(),
        bounded.limits.bytes
    );
}
