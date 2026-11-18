//! Genuine registry/Snapshot/backup controls. No fabricated workflow history.
use super::*;
use std::os::unix::fs::PermissionsExt;

fn record(kind: &str, payload: &Value, p: &OperationalProfile) -> Value {
    flow_model::asset::AssetPayload::parse(kind, payload, p.limits)
        .unwrap()
        .record(p.limits)
        .unwrap()
}

#[test]
fn native_monthly_pin_reader_is_strict_bounded_and_keeps_snapshot_backup_interpretation() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../../profiles/candidates/prepared-python-linux-dx008.json"),
        true,
    )
    .unwrap();
    let base = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join(
            "../../ownlogs/management-20261111/monthly-calendar-partitions01/native-unit-fixtures",
        )
        .join(event_id("command").unwrap());
    std::fs::create_dir_all(&base).unwrap();
    std::fs::set_permissions(&base, std::fs::Permissions::from_mode(0o700)).unwrap();
    let base = base.canonicalize().unwrap();
    let path = base.join("workspace");
    let mut initializer = Initializer::prepare_calendar_contracts(
        &path,
        &event_id("command").unwrap(),
        &p,
        false,
        false,
        false,
        true,
    )
    .unwrap();
    initializer.commit().unwrap();
    initializer.finish().unwrap();
    let mut store = Store::open(&path, &p).unwrap();
    let owner = store.stamp();
    let space = record(
        "partition_space",
        &object!({"axes":["hour"],"members":[
        {"hour":{"tag":"int","decimal":"1709269200"}},
        {"hour":{"tag":"int","decimal":"1710475200"}}]}),
        &p,
    );
    store
        .register_asset_record(&owner, &event_id("command").unwrap(), &space)
        .unwrap();
    let raw = include_bytes!("../../../../tests/fixtures/calendar/monthly/America_New_York.tzif");
    let binding = record(
        "partition_time_axis",
        &object!({
        "space_revision_id":space["record_id"],"axis":"hour","tzif_hex":identity::hex(raw),
        "start_utc":"1672531200","end_utc":"1735689600"}),
        &p,
    );
    store
        .register_asset_record(&owner, &event_id("command").unwrap(), &binding)
        .unwrap();
    drop(store);
    let snapshot = Snapshot::open(&path, &p).unwrap();
    let query = object!({"axis_binding_id":binding["record_id"],"grain":"MONTH",
        "anchor_local_seconds":"1710460800","preceding_grains":"0"});
    let before = snapshot.partition_time_window(&query).unwrap();
    assert_eq!(before["utc_intervals"][0]["start_utc"], "1709269200");
    assert_eq!(before["utc_intervals"][1]["end_utc"], "1711944000");

    // This portable declaration exercises derivation only; it is not inserted as
    // an alleged accepted Definition or monthly workflow birth.
    let definition = object!({"payload":{"tasks":[{"path":"rollup","input_windows":{
        "month":{"input_names":["first","second"],"window":query}}}]}});
    let operation = snapshot.read_operation().unwrap();
    let pins =
        time_window::monthly_pins(&snapshot.connection, &p, &owner, snapshot.cut, &definition)
            .unwrap()
            .unwrap();
    operation.finish(&snapshot.connection, Ok(())).unwrap();
    let check = |candidate: &Value, allowance: Option<usize>| {
        let raw = canonical(candidate, &p).unwrap();
        let retained = json::CanonicalSlice::new(&raw, p.limits).unwrap();
        let operation = snapshot.read_operation().unwrap();
        if let Some(allowance) = allowance {
            let remaining = read_operation::remaining_work(&snapshot.connection);
            read_operation::step(&snapshot.connection, remaining - allowance).unwrap();
        }
        let start = read_operation::remaining_work(&snapshot.connection);
        let result = time_window::verify_monthly_pins(
            &snapshot.connection,
            &p,
            &owner,
            snapshot.cut,
            &definition,
            Some(retained),
        );
        let cost = start - read_operation::remaining_work(&snapshot.connection);
        (operation.finish(&snapshot.connection, result), cost)
    };
    let (result, cost) = check(&pins, None);
    result.unwrap();
    assert!(cost > 0);
    assert_eq!(check(&pins, Some(cost)).0, Ok(()));
    for allowance in [0, cost - 1] {
        assert_eq!(
            check(&pins, Some(allowance)).0,
            Err(Error("RESOURCE_LIMIT"))
        );
    }
    for field in pins["rollup"]["month"].as_object().unwrap().keys() {
        let mut missing = pins.clone();
        missing["rollup"]["month"]
            .as_object_mut()
            .unwrap()
            .remove(field);
        assert_eq!(
            check(&missing, None).0,
            Err(Error("CORRUPT_STORE")),
            "{field}"
        );
        for invalid in [Value::Null, object!(true)] {
            let mut wrong = pins.clone();
            wrong["rollup"]["month"][field] = invalid;
            assert_eq!(
                check(&wrong, None).0,
                Err(Error("CORRUPT_STORE")),
                "{field}"
            );
        }
    }
    let mut invalid = Vec::new();
    for field in [
        "axis_binding_id",
        "space_revision_id",
        "axis",
        "grain",
        "calendar_contract_id",
        "source_digest",
        "anchor_local_seconds",
        "preceding_grains",
        "window_start_local",
        "window_end_local",
    ] {
        let mut wrong = pins.clone();
        wrong["rollup"]["month"][field] = object!("changed");
        invalid.push(wrong);
    }
    for field in ["start_utc", "end_utc", "offset_seconds"] {
        let mut wrong = pins.clone();
        wrong["rollup"]["month"]["utc_intervals"][0][field] = object!("1");
        invalid.push(wrong);
    }
    for value in [object!([]), object!([0, 0]), object!([true, 1])] {
        let mut wrong = pins.clone();
        wrong["rollup"]["month"]["subset"]["member_indices"] = value;
        invalid.push(wrong);
    }
    let mut extra = pins.clone();
    extra["rollup"]["month"]["extra"] = object!(true);
    invalid.push(extra);
    let mut extra = pins.clone();
    extra["rollup"]["unknown"] = pins["rollup"]["month"].clone();
    invalid.push(extra);
    let mut extra = pins.clone();
    extra["unknown"] = pins["rollup"].clone();
    invalid.push(extra);
    invalid.push(Value::Null);
    for wrong in invalid {
        assert_eq!(check(&wrong, None).0, Err(Error("CORRUPT_STORE")));
    }

    let fixture: Value = serde_json::from_slice(include_bytes!(
        "../../../../tests/fixtures/partitions/posix-calendar-libc-v2.json"
    ))
    .unwrap();
    let utc = record(
        "partition_time_axis",
        &object!({
        "space_revision_id":space["record_id"],"axis":"hour","tzif_hex":fixture["cases"][0]["tzif_hex"],
        "start_utc":"1672531200","end_utc":"1735689600"}),
        &p,
    );
    let mut writer = Store::open(&path, &p).unwrap();
    let owner = writer.stamp();
    writer
        .register_asset_record(&owner, &event_id("command").unwrap(), &utc)
        .unwrap();
    drop(writer);
    assert_eq!(snapshot.partition_time_window(&query).unwrap(), before);
    let mut new_query = query.clone();
    new_query["axis_binding_id"] = utc["record_id"].clone();
    assert!(snapshot.partition_time_window(&new_query).is_err());
    drop(snapshot);
    let current = Snapshot::open(&path, &p).unwrap();
    let changed = current.partition_time_window(&new_query).unwrap();
    assert_eq!(changed["utc_intervals"][0]["start_utc"], "1709251200");
    assert_ne!(
        changed["calendar_contract_id"],
        before["calendar_contract_id"]
    );
    drop(current);
    let backup_path = base.join("backup");
    backup(&path, &backup_path, &p).unwrap();
    let restored = base.join("restored");
    restore(&backup_path, &restored, &p).unwrap();
    let inactive = Snapshot::open(&restored, &p).unwrap();
    assert_eq!(
        inactive.partition_time_window(&query).unwrap()["utc_intervals"],
        before["utc_intervals"]
    );
    assert!(Store::open(&restored, &p).is_err());
    println!(
        "MONTHLY_PIN native_query_work={cost} exact/one-short/zero/null/late-corruption PASS; held Snapshot/calendar update/native backup/inactive restore PASS"
    );
}
