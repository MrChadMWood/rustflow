//! Real registered metadata, with diagnostic work observations, not calibration.
use super::*;
use std::{fs, os::unix::fs::PermissionsExt, path::PathBuf, time::Instant};

fn read_case(store: &Store<'_>, record: &Value, cut: i64, mode: &str) -> Value {
    let c = &store.connection;
    let p = store.profile;
    let owner = store.stamp();
    let id = record["record_id"].as_str().unwrap();
    let operation = read_operation::Operation::begin(c, p, Instant::now()).unwrap();
    let budget = read_operation::remaining_work(c);
    let view_first = matches!(mode, "view_only" | "view_then_ordinary");
    let load = |view| {
        if view {
            read_asset_view(c, p, &owner, cut, id, "asset_key")
        } else {
            read(c, p, &owner, cut, id, Kind::Asset("asset_key"))
        }
    };
    let started = Instant::now();
    let first = load(view_first);
    let first_ns = started.elapsed().as_nanos();
    let first_work = budget - read_operation::remaining_work(c);
    let first = first.unwrap();
    assert_eq!(&*first, record);
    let path = first["payload"]["path"].as_array().unwrap();
    let path_length = path.len();
    let path_capacity = path.capacity();
    let path_text_bytes: usize = path.iter().map(|part| part.as_str().unwrap().len()).sum();
    let second = if matches!(mode, "ordinary_then_view" | "view_then_ordinary") {
        let started = Instant::now();
        let value = load(!view_first);
        let elapsed = started.elapsed().as_nanos();
        let work = budget - read_operation::remaining_work(c) - first_work;
        let value = value.unwrap();
        assert_eq!(&*value, record);
        Some((elapsed.to_string(), work))
    } else {
        None
    };
    let retained = read_operation::retained_cache(c);
    operation.finish(c, Ok(())).unwrap();
    object!({"mode":mode,"first_work":first_work,"first_call_ns":first_ns.to_string(),
        "payload_path_length":path_length,"payload_path_capacity_slots":path_capacity,
        "payload_path_text_bytes":path_text_bytes,
        "second_call_ns_and_work":second,"retained_cache_rows_and_wire_bytes":retained})
}

#[test]
#[ignore = "real metadata byte/node/history accounting diagnostic, not allocation or weight calibration"]
fn diagnose_registered_context_authentication_dimensions() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let target = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target")
        .canonicalize()
        .unwrap();
    let out = target.join(format!(
        "context-authentication-dimensions-{}",
        event_id("command").unwrap()
    ));
    fs::create_dir(&out).unwrap();
    fs::set_permissions(&out, fs::Permissions::from_mode(0o700)).unwrap();
    eprintln!(
        "context_authentication_dimensions_directory={}",
        out.display()
    );
    let mut cases = Vec::new();
    // Single-string cases at 120/504 padding bytes match the encoded lengths
    // of the 8/32-segment cases, separating value-node count from wire length.
    for (segments, padding) in [
        (1, 8),
        (1, 120),
        (1, 256),
        (1, 504),
        (1, 1024),
        (8, 8),
        (32, 8),
    ] {
        let root = out.join(format!("workspace-{segments}-{padding}"));
        initialize(&root, &event_id("command").unwrap(), &p).unwrap();
        let mut store = Store::open(&root, &p).unwrap();
        let path: Vec<_> = (0..segments)
            .map(|index| format!("s{index:03}-{}", "x".repeat(padding)))
            .collect();
        let record = flow_model::asset::AssetPayload::parse(
            "asset_key",
            &object!({"namespace":"diagnostic","path":path}),
            p.limits,
        )
        .unwrap()
        .record(p.limits)
        .unwrap();
        store
            .register_asset_record(&store.stamp(), &event_id("command").unwrap(), &record)
            .unwrap();
        let wire = canonical(&record["payload"], &p).unwrap();
        fs::write(
            out.join(format!("payload-{segments}-{padding}.json")),
            &wire,
        )
        .unwrap();
        for unrelated_records in [0, 64] {
            if unrelated_records != 0 {
                for index in 0..unrelated_records {
                    let extra = flow_model::asset::AssetPayload::parse(
                        "asset_key",
                        &object!({"namespace":"history","path":[format!("h{index:03}")]}),
                        p.limits,
                    )
                    .unwrap()
                    .record(p.limits)
                    .unwrap();
                    store
                        .register_asset_record(
                            &store.stamp(),
                            &event_id("command").unwrap(),
                            &extra,
                        )
                        .unwrap();
                }
            }
            let header = state(&store.connection).unwrap();
            let cut = header["last_sequence"]
                .as_str()
                .unwrap()
                .parse::<i64>()
                .unwrap();
            let backup = out.join(format!(
                "input-{segments}-{padding}-{unrelated_records}.sqlite"
            ));
            store
                .connection
                .backup(rusqlite::MAIN_DB, &backup, None)
                .unwrap();
            let writes = store.connection.total_changes();
            let io_before = fs::read_to_string("/proc/self/io").unwrap();
            let status_before = fs::read_to_string("/proc/self/status").unwrap();
            let modes = [
                "ordinary_only",
                "view_only",
                "ordinary_then_view",
                "view_then_ordinary",
            ];
            let mut samples = Vec::new();
            for round in 0..8 {
                // Rotate mode order; page/OS warmth is still uncontrolled.
                for offset in 0..modes.len() {
                    let mode = modes[(round + offset) % modes.len()];
                    samples.push(read_case(&store, &record, cut, mode));
                }
            }
            assert_eq!(store.connection.total_changes(), writes);
            assert_eq!(state(&store.connection).unwrap(), header);
            let row = object!({"segments":segments,"segment_padding_bytes":padding,
                "unrelated_registered_records":unrelated_records,"payload_value_nodes":3+segments,
                "canonical_payload_bytes":wire.len(),"payload_sha256":identity::blob_digest(&wire),
                "record_id":record["record_id"],"input_backup":backup.file_name().unwrap().to_str().unwrap(),
                "input_backup_sha256":identity::blob_digest(&fs::read(&backup).unwrap()),
                "original_parser_work":p.limit("parser_work").unwrap(),"samples":samples,
                "process_io_before":io_before,"process_io_after":fs::read_to_string("/proc/self/io").unwrap(),
                "process_status_before":status_before,"process_status_after":fs::read_to_string("/proc/self/status").unwrap()});
            eprintln!(
                "context_authentication_dimensions_case {}",
                object!({
                "segments":segments,"padding":padding,"history":unrelated_records,
                "payload_bytes":wire.len(),"samples":row["samples"]})
            );
            cases.push(row);
        }
    }
    fs::write(out.join("measurements.json"), serde_json::to_vec_pretty(&object!({
        "scope":"REAL_REGISTERED_METADATA_DIAGNOSTIC_NOT_WEIGHT_OR_ALLOCATION_QUALIFICATION",
        "cases":cases,"limitations":[
            "no allocation profiler available; retained wire bytes and OS snapshots are not heap traffic or peak memory",
            "native call timing excludes operation begin/finish and destruction; no calibrated CPU or timing-tail claim",
            "fresh operation means cold proof cache, not cold SQLite or OS pages",
            "fixed shape/history order, rotated per-round mode order, one writer connection; no concurrency qualification",
            "synthetic asset names use native registration/authority; not predecessor workload or release qualification",
            "no SQL row changes during reads; not whole-filesystem equivalence; backups restore inactive",
            "ordinary/view cold and warm sequences expose charging coverage, not replacement weight approval",
            "existing profiles, charges and upstream reservation unchanged"]})).unwrap()).unwrap();
}
