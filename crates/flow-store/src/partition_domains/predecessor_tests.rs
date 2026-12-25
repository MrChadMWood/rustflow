//! Genuine native root/cut and complete inherited-operation predecessor controls.
use super::*;
use crate::test_scratch::Scratch;
use flow_core::partition::predecessor::PredecessorRange;
use flow_model::partition::window::LocalGrain;
use std::time::Instant;

#[cfg(target_os = "linux")]
#[path = "predecessor_tests/daily_condition.rs"]
mod daily_condition;

pub(super) struct Fixture {
    _scratch: Scratch,
    pub(super) path: std::path::PathBuf,
    pub(super) owner: OwnerStamp,
    pub(super) binding: String,
    pub(super) birth: i64,
    pub(super) space: String,
    pub(super) members: Vec<Value>,
}

pub(super) fn fixture(p: &OperationalProfile) -> Fixture {
    let mut raw = b"TZif\0".to_vec();
    raw.extend_from_slice(&[0; 15]);
    for count in [0u32, 0, 0, 0, 1, 2] {
        raw.extend_from_slice(&count.to_be_bytes());
    }
    raw.extend_from_slice(&0i32.to_be_bytes());
    raw.extend_from_slice(&[0, 0]);
    raw.extend_from_slice(b"X\0");
    fixture_with_tzif(p, &raw, 9 * 86400, 14 * 86400)
}

pub(super) fn fixture_with_tzif(
    p: &OperationalProfile,
    raw: &[u8],
    start: i64,
    end: i64,
) -> Fixture {
    let scratch = Scratch::new("predecessor-native");
    let path = scratch.path().join("workspace");
    let event = |n| format!("command:r128:{n:032x}");
    initialize(&path, &event(1), p).unwrap();
    let mut store = Store::open(&path, p).unwrap();
    let owner = store.stamp();
    let mut members: Vec<Value> = (10..13).flat_map(|day| ["a", "b"].map(move |tenant| {
        object!({"day":{"tag":"int","decimal":(day * 86400).to_string()},"tenant":{"tag":"text","value":tenant}})
    })).collect();
    members.sort_by_key(|value| serde_json::to_vec(value).unwrap());
    let space = flow_model::asset::AssetPayload::parse(
        "partition_space",
        &object!({"axes":["day","tenant"],"members":members}),
        p.limits,
    )
    .unwrap()
    .record(p.limits)
    .unwrap();
    store
        .register_asset_record(&owner, &event(2), &space)
        .unwrap();
    let hex: String = raw.iter().map(|byte| format!("{byte:02x}")).collect();
    let binding = flow_model::asset::AssetPayload::parse(
        "partition_time_axis",
        &object!({
            "space_revision_id":space["record_id"],"axis":"day","tzif_hex":hex,
            "start_utc":start.to_string(),"end_utc":end.to_string()
        }),
        p.limits,
    )
    .unwrap()
    .record(p.limits)
    .unwrap();
    let receipt = store
        .register_asset_record(&owner, &event(3), &binding)
        .unwrap();
    Fixture {
        _scratch: scratch,
        path,
        owner,
        binding: binding["record_id"].as_str().unwrap().into(),
        birth: receipt["committed_sequence"]
            .as_str()
            .unwrap()
            .parse()
            .unwrap(),
        space: space["record_id"].as_str().unwrap().into(),
        members,
    }
}

pub(super) fn profile() -> OperationalProfile {
    flow_model::profile::parse(
        include_bytes!("../../../../profiles/candidates/prepared-python-linux.json"),
        true,
    )
    .unwrap()
}

fn range() -> PredecessorRange {
    PredecessorRange::new(LocalGrain::Day, 10 * 86400, 13 * 86400, 1).unwrap()
}

#[test]
fn native_predecessor_preview_is_bounded_and_preserves_complete_coordinates() {
    let p = profile();
    let fixture = fixture(&p);
    let snapshot = Snapshot::open(&fixture.path, &p).unwrap();
    let before = state(&snapshot.connection).unwrap();
    let changes = snapshot.connection.total_changes();
    let operation =
        read_operation::Operation::begin(&snapshot.connection, &p, snapshot.opened_at).unwrap();
    let initial = read_operation::remaining_work(&snapshot.connection);
    let preview = snapshot
        .partition_predecessors(&fixture.binding, range())
        .unwrap();
    let work = initial - read_operation::remaining_work(&snapshot.connection);
    operation.finish(&snapshot.connection, Ok(())).unwrap();
    assert_eq!(preview["authority"], "REGISTERED_PREDECESSOR_PREVIEW");
    assert_eq!(preview["workflow_consumption"], "NOT_INFERRED");
    assert_eq!(preview["native_checks"], "NOT_RUN");
    assert_eq!(preview["publication"], "NOT_PUBLISHED");
    assert_eq!(preview["relation"]["pairs"].as_array().unwrap().len(), 4);
    assert_eq!(
        preview["seed_requirements"]["member_indices"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    let proof_operation =
        read_operation::Operation::begin(&snapshot.connection, &p, snapshot.opened_at).unwrap();
    let (_, plan) = predecessor::resolve(
        &snapshot.connection,
        &p,
        &fixture.owner,
        snapshot.cut,
        &fixture.binding,
        range(),
    )
    .unwrap();
    let space = pinned_space(
        &snapshot.connection,
        &p,
        &fixture.owner,
        snapshot.cut,
        plan.relation.source_space_revision_id(),
    )
    .unwrap();
    for &(from, to) in plan.relation.pairs() {
        let a = &space.space().members[from];
        let b = &space.space().members[to];
        assert_eq!(a["tenant"], b["tenant"]);
        let utc = |member: &std::collections::BTreeMap<String, Value>| {
            member["day"]["decimal"]
                .as_str()
                .unwrap()
                .parse::<i64>()
                .unwrap()
        };
        assert_eq!(utc(b) - utc(a), 86400);
    }
    proof_operation
        .finish(&snapshot.connection, Ok(()))
        .unwrap();
    for allowance in [0, work - 1, work] {
        let operation =
            read_operation::Operation::begin(&snapshot.connection, &p, snapshot.opened_at).unwrap();
        let remaining = read_operation::remaining_work(&snapshot.connection);
        read_operation::step(&snapshot.connection, remaining - allowance).unwrap();
        let result = snapshot.partition_predecessors(&fixture.binding, range());
        if allowance == work {
            assert_eq!(result.unwrap(), preview);
            assert_eq!(read_operation::remaining_work(&snapshot.connection), 0);
            operation.finish(&snapshot.connection, Ok(())).unwrap();
        } else {
            assert!(matches!(result, Err(Error("RESOURCE_LIMIT"))));
            assert_eq!(
                operation.finish(&snapshot.connection, Ok(())),
                Err(Error("RESOURCE_LIMIT"))
            );
        }
    }
    assert_eq!(
        snapshot
            .partition_predecessors(&fixture.binding, range())
            .unwrap(),
        preview
    );
    assert_eq!(state(&snapshot.connection).unwrap(), before);
    assert_eq!(snapshot.connection.total_changes(), changes);
    let reply_bytes = canonical(&preview, &p).unwrap().len();
    drop(snapshot);
    for (bytes, success) in [(reply_bytes, true), (reply_bytes - 1, false), (0, false)] {
        let mut bounded = profile();
        bounded.query_bytes = bytes;
        let reader = Snapshot::open(&fixture.path, &bounded).unwrap();
        let before = state(&reader.connection).unwrap();
        let result = reader.partition_predecessors(&fixture.binding, range());
        if success {
            assert_eq!(result.unwrap(), preview);
        } else {
            assert!(matches!(result, Err(Error("RESOURCE_LIMIT"))));
        }
        assert_eq!(state(&reader.connection).unwrap(), before);
    }
    println!(
        "native_predecessor_complete_work={work} reply_bytes={reply_bytes} exact_short_zero_fresh=true unchanged_state=true"
    );
    std::fs::remove_dir_all(fixture.path).unwrap();
}

#[test]
fn native_predecessor_warm_derivation_never_lends_birth_owner_or_receipt_authority() {
    let p = profile();
    let fixture = fixture(&p);
    let snapshot = Snapshot::open(&fixture.path, &p).unwrap();
    let before = state(&snapshot.connection).unwrap();
    let operation =
        read_operation::Operation::begin(&snapshot.connection, &p, Instant::now()).unwrap();
    predecessor::resolve(
        &snapshot.connection,
        &p,
        &fixture.owner,
        snapshot.cut,
        &fixture.binding,
        range(),
    )
    .unwrap();
    assert!(matches!(
        predecessor::resolve(
            &snapshot.connection,
            &p,
            &fixture.owner,
            fixture.birth - 1,
            &fixture.binding,
            range()
        ),
        Err(Error("PARTITION_REFERENCE_UNAVAILABLE_AT_CUT"))
    ));
    let wrong = OwnerStamp {
        incarnation: "incarnation:r128:ffffffffffffffffffffffffffffffff".into(),
        generation: fixture.owner.generation,
    };
    assert!(matches!(
        predecessor::resolve(
            &snapshot.connection,
            &p,
            &wrong,
            snapshot.cut,
            &fixture.binding,
            range()
        ),
        Err(Error("CORRUPT_STORE"))
    ));
    let absent = format!("partition_time_axis:sha256:{}", "f".repeat(64));
    assert!(matches!(
        predecessor::resolve(
            &snapshot.connection,
            &p,
            &fixture.owner,
            snapshot.cut,
            &absent,
            range()
        ),
        Err(Error("PARTITION_REFERENCE_UNAVAILABLE_AT_CUT"))
    ));
    operation.finish(&snapshot.connection, Ok(())).unwrap();
    assert_eq!(state(&snapshot.connection).unwrap(), before);
    drop(snapshot);
    // New operation/context must detect damaged retained evidence, rather than
    // inherit the earlier immutable calendar's authorization.
    let connection = Connection::open(fixture.path.join("metadata.sqlite")).unwrap();
    for sql in [
        "DELETE FROM records WHERE record_id=?1",
        "DELETE FROM intents WHERE committed_sequence=?2 AND operation='register_asset_record'",
        "UPDATE records SET created_sequence=created_sequence+1 WHERE record_id=?1",
    ] {
        connection
            .execute_batch("SAVEPOINT predecessor_damage")
            .unwrap();
        if sql.contains("?2") {
            connection
                .execute(sql, params![fixture.binding, fixture.birth])
                .unwrap();
        } else {
            connection.execute(sql, [&fixture.binding]).unwrap();
        }
        let operation = read_operation::Operation::begin(&connection, &p, Instant::now()).unwrap();
        let result = predecessor::resolve(
            &connection,
            &p,
            &fixture.owner,
            fixture.birth,
            &fixture.binding,
            range(),
        );
        assert_eq!(
            operation.finish(&connection, result.map(|_| ())),
            Err(Error("CORRUPT_STORE"))
        );
        connection
            .execute_batch("ROLLBACK TO predecessor_damage; RELEASE predecessor_damage")
            .unwrap();
        let operation = read_operation::Operation::begin(&connection, &p, Instant::now()).unwrap();
        predecessor::resolve(
            &connection,
            &p,
            &fixture.owner,
            fixture.birth,
            &fixture.binding,
            range(),
        )
        .unwrap();
        operation.finish(&connection, Ok(())).unwrap();
    }
    drop(connection);
    std::fs::remove_dir_all(fixture.path).unwrap();
}

#[test]
fn native_predecessor_warmed_proofs_still_obey_the_real_reader_deadline() {
    let p = profile();
    let fixture = fixture(&p);
    let snapshot = Snapshot::open(&fixture.path, &p).unwrap();
    let before = state(&snapshot.connection).unwrap();
    let operation =
        read_operation::Operation::begin(&snapshot.connection, &p, snapshot.opened_at).unwrap();
    let preview = snapshot
        .partition_predecessors(&fixture.binding, range())
        .unwrap();
    crate::deadline_clock::elapse(std::time::Duration::from_millis(
        p.limit("reader_lifetime_ms").unwrap() as u64,
    ));
    assert_eq!(
        snapshot.partition_predecessors(&fixture.binding, range()),
        Err(Error("ARTIFACT_DEADLINE"))
    );
    assert_eq!(
        operation.finish(&snapshot.connection, Ok(())),
        Err(Error("ARTIFACT_DEADLINE"))
    );
    assert_eq!(state(&snapshot.connection).unwrap(), before);
    drop(snapshot);
    let fresh = Snapshot::open(&fixture.path, &p).unwrap();
    assert_eq!(
        fresh
            .partition_predecessors(&fixture.binding, range())
            .unwrap(),
        preview
    );
    assert_eq!(state(&fresh.connection).unwrap(), before);
    drop(fresh);
    std::fs::remove_dir_all(fixture.path).unwrap();
}

#[test]
fn native_predecessor_uses_pinned_future_calendar_for_23_and_25_hour_days() {
    let p = profile();
    let fixture = fixture(&p);
    let cases: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/partitions/posix-calendar-libc-v2.json"
    ))
    .unwrap();
    let case = &cases["cases"][2];
    let (pairs, remainder) = case["tzif_hex"]
        .as_str()
        .unwrap()
        .as_bytes()
        .as_chunks::<2>();
    assert!(remainder.is_empty());
    let raw: Vec<_> = pairs
        .iter()
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect();
    let mut store = Store::open(&fixture.path, &p).unwrap();
    let owner = store.stamp();
    let mut controls = Vec::new();
    for (index, (interval, before, after, hours)) in [(2, 18000, 14400, 23), (3, 14400, 18000, 25)]
        .into_iter()
        .enumerate()
    {
        let transition = case["intervals"][interval]["end_utc"].as_i64().unwrap();
        let start_local = (transition - before).div_euclid(86400) * 86400;
        let first = start_local + before;
        let second = start_local + 86400 + after;
        assert_eq!(second - first, hours * 3600);
        let mut members: Vec<_> = [first, second].into_iter().map(|utc| object!({
            "day":{"tag":"int","decimal":utc.to_string()},"tenant":{"tag":"text","value":"a"}
        })).collect();
        members.sort_by_key(|value| serde_json::to_vec(value).unwrap());
        let first_text = first.to_string();
        let second_text = second.to_string();
        let first_index = members
            .iter()
            .position(|member| member["day"]["decimal"].as_str() == Some(first_text.as_str()))
            .unwrap();
        let second_index = members
            .iter()
            .position(|member| member["day"]["decimal"].as_str() == Some(second_text.as_str()))
            .unwrap();
        let space = flow_model::asset::AssetPayload::parse(
            "partition_space",
            &object!({"axes":["day","tenant"],"members":members}),
            p.limits,
        )
        .unwrap()
        .record(p.limits)
        .unwrap();
        store
            .register_asset_record(
                &owner,
                &format!("command:r128:{:032x}", 4 + index * 2),
                &space,
            )
            .unwrap();
        let start_utc = first - 2 * 86400;
        let end_utc = second + 2 * 86400;
        let binding = flow_model::asset::AssetPayload::parse(
            "partition_time_axis",
            &object!({
                "space_revision_id":space["record_id"],"axis":"day","tzif_hex":case["tzif_hex"],
                "start_utc":start_utc.to_string(),"end_utc":end_utc.to_string()
            }),
            p.limits,
        )
        .unwrap()
        .record(p.limits)
        .unwrap();
        store
            .register_asset_record(
                &owner,
                &format!("command:r128:{:032x}", 5 + index * 2),
                &binding,
            )
            .unwrap();
        let calendar_id = identity::content_id(
            "contract",
            &object!({
                "kind":"PINNED_TZIF_CALENDAR_V2","source_digest":identity::blob_digest(&raw),
                "start_utc":start_utc.to_string(),"end_utc":end_utc.to_string(),
                "future_rules":"POSIX_TZIF_V2_V3_FINITE","leap_seconds":"REFUSED"
            }),
            p.limits,
        )
        .unwrap();
        controls.push((
            binding,
            PredecessorRange::new(LocalGrain::Day, start_local, start_local + 2 * 86400, 1)
                .unwrap(),
            first_index,
            second_index,
            calendar_id,
        ));
    }
    drop(store);
    let snapshot = Snapshot::open(&fixture.path, &p).unwrap();
    let before = state(&snapshot.connection).unwrap();
    for (binding, range, first, second, calendar_id) in controls {
        let data = snapshot
            .partition_predecessors(binding["record_id"].as_str().unwrap(), range)
            .unwrap();
        assert_eq!(data["relation"]["pairs"], object!([[first, second]]));
        assert_eq!(
            data["seed_requirements"]["member_indices"],
            object!([first])
        );
        assert_eq!(data["calendar_contract_id"], calendar_id);
        assert_eq!(data["start_utc"], binding["payload"]["start_utc"]);
        assert_eq!(data["end_utc"], binding["payload"]["end_utc"]);
    }
    assert_eq!(state(&snapshot.connection).unwrap(), before);
    drop(snapshot);
    std::fs::remove_dir_all(fixture.path).unwrap();
}
