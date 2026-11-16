//! Fresh partition-writer attribution from read-only declaration templates.
use super::*;
use flow_model::source::CapturedSource;
use std::io::Read;

fn bounded(path: &std::path::Path, maximum: usize) -> Vec<u8> {
    let mut bytes = Vec::new();
    fs::File::open(path)
        .unwrap()
        .take(maximum.checked_add(1).unwrap() as u64)
        .read_to_end(&mut bytes)
        .unwrap();
    assert!(bytes.len() <= maximum);
    bytes
}

struct Template {
    command: Value,
    construction: Value,
    environment: Value,
    assets: Vec<Value>,
    source: Vec<u8>,
    source_record: Value,
}

fn record(c: &Connection, p: &OperationalProfile, domain: &str) -> Value {
    let (id_bytes, body_bytes): (i64, i64) = c
        .query_row(
            "SELECT length(CAST(record_id AS BLOB)),length(canonical_body) FROM records WHERE domain=?1 ORDER BY record_id LIMIT 1",
            [domain],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(usize::try_from(id_bytes).unwrap(), domain.len() + 8 + 64);
    assert!(body_bytes >= 0 && body_bytes as u64 <= p.limits.bytes as u64);
    let (id, bytes): (String, Vec<u8>) = c.query_row(
        "SELECT record_id,canonical_body FROM records WHERE domain=?1 ORDER BY record_id LIMIT 1",
        [domain], |row| Ok((row.get(0)?,row.get(1)?)),
    ).unwrap();
    let payload = json::parse(&bytes, p.limits).unwrap();
    assert_eq!(
        identity::content_id(domain, &payload, p.limits).unwrap(),
        id
    );
    object!({"schema_version":1,"record_type":domain,"record_id":id,"payload":payload})
}

fn load_template(p: &OperationalProfile, parent: &std::path::Path) -> Template {
    let case = PathBuf::from(
        std::env::var_os("RF_PARTITION_WRITER_TEMPLATE")
            .expect("set fresh first-refusal case directory"),
    );
    let measurement: Value =
        serde_json::from_slice(&bounded(&case.join("measurements.json"), p.limits.bytes)).unwrap();
    assert_eq!(
        measurement["scope"],
        "FRESH_INITIAL_PARTITION_REFUSAL_ONLY_NOT_QUALIFICATION"
    );
    assert_eq!(measurement["work"], 100000);
    assert_eq!(measurement["observed_error"], "RESOURCE_LIMIT");
    let profile_bytes = bounded(&case.join("measurement-profile.json"), p.limits.bytes);
    assert_eq!(
        identity::blob_digest(&profile_bytes),
        format!("sha256:{}", measurement["profile_sha256"].as_str().unwrap())
    );
    assert_eq!(
        flow_model::profile::parse(&profile_bytes, true)
            .unwrap()
            .profile_id,
        p.profile_id
    );
    // Even SQLite's read-only WAL bookkeeping belongs on a copy, not the
    // retained pending producer. Neither the copy nor original is opened Store.
    let original = case.join("retained-workspace-and-inputs/workspace");
    let copy = parent.join("template-copy");
    fs::create_dir(&copy).unwrap();
    fs::set_permissions(&copy, fs::Permissions::from_mode(0o700)).unwrap();
    let mut remaining = p.limit("parser_memory_bytes").unwrap() as u64;
    let mut files = 0;
    for entry in fs::read_dir(&original).unwrap() {
        files += 1;
        assert!(files <= p.query_rows);
        let entry = entry.unwrap();
        let name = entry.file_name().into_string().unwrap();
        assert!(entry.file_type().unwrap().is_file());
        assert!(
            matches!(
                name.as_str(),
                "format.json"
                    | "init-request.json"
                    | "metadata.sqlite"
                    | "metadata.sqlite-wal"
                    | "metadata.sqlite-shm"
                    | "owner.lock"
                    | "retention.lock"
            ) || (name.starts_with("source-") && name.ends_with(".utf8"))
        );
        remaining = remaining
            .checked_sub(entry.metadata().unwrap().len())
            .unwrap();
        fs::copy(entry.path(), copy.join(name)).unwrap();
    }
    let reader = Snapshot::open(&copy, p).unwrap();
    assert_eq!(
        reader
            .connection
            .query_row(
                "SELECT count(*) FROM source_commands WHERE terminal_sequence IS NULL",
                [],
                |row| row.get::<_, i64>(0)
            )
            .unwrap(),
        1
    );
    let operation =
        read_operation::Operation::begin(&reader.connection, p, reader.opened_at).unwrap();
    let start = initial(
        &reader.connection,
        p,
        "command:r128:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
    )
    .unwrap()
    .unwrap();
    let construction = constructions::read(
        &reader.connection,
        p,
        start["children"]["construction"].as_str().unwrap(),
    )
    .unwrap()
    .unwrap()
    .into_owned(&reader.connection)
    .unwrap();
    let command = start["command"].clone();
    drop(start);
    operation.finish(&reader.connection, Ok(())).unwrap();
    assert_eq!(
        construction["definition"]["payload"]["tasks"]
            .as_array()
            .unwrap()
            .len(),
        6
    );
    let source_record = record(&reader.connection, p, "source_snapshot");
    let digest = source_record["payload"]["source_blob"].as_str().unwrap();
    let source = reader
        ._root
        .read(
            &format!("source-{}.utf8", digest.strip_prefix("sha256:").unwrap()),
            p.limit("source_bytes").unwrap(),
        )
        .unwrap()
        .unwrap();
    assert_eq!(identity::blob_digest(&source), digest);
    let assets = [
        "partition_space",
        "partition_time_axis",
        "partition_mapping",
    ]
    .into_iter()
    .map(|domain| record(&reader.connection, p, domain))
    .collect();
    Template {
        command,
        construction,
        environment: record(&reader.connection, p, "environment"),
        assets,
        source,
        source_record,
    }
}

fn fresh_producer<'a>(
    p: &'a OperationalProfile,
    template: &Template,
    root: &std::path::Path,
) -> (Store<'a>, Value) {
    initialize(root, &event_id("command").unwrap(), p).unwrap();
    // Match the original three registry-only owners, then hold the fourth
    // fresh owner continuously through SOURCE setup and measured rejection.
    for asset in &template.assets {
        let mut store = Store::open(root, p).unwrap();
        store
            .register_asset_record(&store.stamp(), &event_id("command").unwrap(), asset)
            .unwrap();
    }
    let mut store = Store::open(root, p).unwrap();
    let owner = store.stamp();
    assert_eq!(owner.generation, 5);
    let mut command = template.command.clone();
    command["workspace"] = state(&store.connection).unwrap()["workspace_id"].clone();
    command["expected_incarnation"] = owner.incarnation.clone().into();
    let children: Value = ROLES
        .iter()
        .map(|role| {
            (
                role.to_string(),
                Value::String(event_id("command").unwrap()),
            )
        })
        .collect::<serde_json::Map<_, _>>()
        .into();
    let captured = CapturedSource::capture(
        &template.source,
        "python",
        template.source_record["payload"]["capture_policy_id"]
            .as_str()
            .unwrap(),
        p.limits,
        source_capture_budget(p).unwrap(),
    )
    .unwrap();
    assert_eq!(captured.record(), &template.source_record);
    store
        .begin_source_command(
            &command,
            &children,
            captured.record()["record_id"].as_str().unwrap(),
            template.environment["record_id"].as_str().unwrap(),
        )
        .unwrap();
    assert_eq!(state(&store.connection).unwrap()["last_sequence"], "10");
    store
        .register_source_capture_policy(
            &owner,
            children["capture_policy"].as_str().unwrap(),
            &flow_model::capture_policy::record(p).unwrap(),
        )
        .unwrap();
    store
        .register_task_execution_policy(
            &owner,
            children["execution_policy"].as_str().unwrap(),
            &flow_model::execution_policy::record(p).unwrap(),
        )
        .unwrap();
    let mut capture = store
        .prepare_source_capture(&owner, children["capture"].as_str().unwrap(), captured)
        .unwrap();
    capture.install().unwrap();
    capture.commit().unwrap();
    store
        .register_environment(
            &owner,
            children["environment"].as_str().unwrap(),
            &template.environment,
        )
        .unwrap();
    let scope = object!({"source_snapshot_ids":[template.source_record["record_id"]],"environment_id":template.environment["record_id"]});
    let approval = store
        .approve_trusted_compile(&owner, children["approval"].as_str().unwrap(), &scope)
        .unwrap();
    let request = object!({"argv":["/synthetic/partition-refusal-builder"]});
    let mut bindings = template.construction["bindings"].clone();
    bindings["approval_id"] = approval["record"]["record_id"].clone();
    bindings["launch_id"] = children["launch"].clone();
    bindings["launch_request_digest"] =
        identity::blob_digest(&canonical(&request, p).unwrap()).into();
    store.begin_construction(&owner,children["construction"].as_str().unwrap(),&object!({"operation":"trusted_builder","arguments":command["arguments"],"profile_id":p.profile_id,"trust_project":true}),&bindings).unwrap();
    let launch = store
        .begin_launch(children["launch"].as_str().unwrap(), &request)
        .unwrap();
    let process = object!({"pid":"123","start_ticks":"456","boot_id":"synthetic-partition-writer","containment":"synthetic-partition-writer","channel_id":"synthetic-partition-writer"});
    store.register_launch(&launch, &process).unwrap();
    drop(store.permit_launch(&launch).unwrap());
    let exit = store
        .record_launch_exit(&launch, &process, Some(0), None)
        .unwrap();
    let old = &template.construction;
    let mut proposal = object!({"definition":old["definition"],"source_map":old["source_map"],"implementation_identity":old["implementation_identity"],"implementation_descriptor":old["implementation_descriptor"],"process_receipt":exit});
    if let Some(resolutions) = old.get("configuration_resolutions") {
        proposal["configuration_resolutions"] = resolutions.clone();
    }
    store
        .commit_construction(
            &owner,
            children["construction"].as_str().unwrap(),
            &proposal,
        )
        .unwrap();
    assert_eq!(state(&store.connection).unwrap()["last_sequence"], "22");
    (store, command)
}

#[test]
#[ignore = "fresh native partition-writer attribution with synthetic builder testimony; not profile/public-journey qualification"]
fn diagnose_actual_partition_rejection_writer() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/prepared-python-linux.json"),
        true,
    )
    .unwrap();
    let parent = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target")
        .canonicalize()
        .unwrap()
        .join(format!("partition-writer-{}", event_id("command").unwrap()));
    fs::create_dir(&parent).unwrap();
    fs::set_permissions(&parent, fs::Permissions::from_mode(0o700)).unwrap();
    let template = load_template(&p, &parent);
    let mut observations = Vec::new();
    eprintln!("partition_writer_directory={}", parent.display());
    for budget in [100000, 150000, 200000] {
        let root = parent.join(format!("writer-{budget}"));
        let (mut store, command) = fresh_producer(&p, &template, &root);
        let before = image(&store.connection);
        let changes = store.connection.total_changes();
        let mut meter = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/prepared-python-linux.json"),
            true,
        )
        .unwrap();
        // Work-only test injection. Original JSON/document/query/write bounds
        // and stored profile identity remain unchanged; not a successor profile.
        meter.payload["limits"]["parser_work"] = budget.to_string().into();
        take_rejection_copy_entry();
        take_selection_rejection_copies();
        let cpu_before = fs::read_to_string("/proc/self/stat").unwrap();
        let io_before = fs::read_to_string("/proc/self/io").unwrap();
        let started = Instant::now();
        let operation =
            read_operation::Operation::begin(&store.connection, &meter, started).unwrap();
        let probe = rejection_writer_phase_probe::Probe::arm(&store.connection);
        let result =
            store.reject_source_partition_selection(command["command_id"].as_str().unwrap());
        let call_ns = started.elapsed().as_nanos().to_string();
        let phases = probe.finish();
        let used = budget - read_operation::remaining_work(&store.connection);
        let phase_work: usize = phases.iter().map(|(_, _, work)| work).sum();
        let tail_work = used.checked_sub(phase_work).unwrap();
        let copy_entry = take_rejection_copy_entry();
        let copies = take_selection_rejection_copies();
        let result = operation.finish(&store.connection, result);
        let operation_ns = started.elapsed().as_nanos().to_string();
        let cpu_after = fs::read_to_string("/proc/self/stat").unwrap();
        let io_after = fs::read_to_string("/proc/self/io").unwrap();
        assert!(store.connection.is_autocommit());
        let (outcome, body_bytes) = match result {
            Ok(body) => {
                assert_eq!(body["rejection_code"], "PREDECESSOR_STATE_SET_MISMATCH");
                assert_eq!(body["refusal_stage"], "ORIGINAL_SOURCE_PARTITION_SELECTION");
                assert_eq!(body["committed_sequence"], "23");
                assert_eq!(copies, 1);
                (
                    "DURABLE_EXPECTED_REJECTION",
                    Some(canonical(&body, &p).unwrap().len()),
                )
            }
            Err(Error("RESOURCE_LIMIT")) => {
                assert_eq!(image(&store.connection), before);
                ("RESOURCE_LIMIT_NO_TERMINAL", None)
            }
            Err(error) => panic!("unexpected partition writer refusal: {error:?}"),
        };
        observations.push(object!({"budget":budget,"outcome":outcome,"body_bytes":body_bytes,"work":used,"unclosed_phase_tail_work":tail_work,"copy_entry_remaining":copy_entry,"body_copies":copies,"call_ns":call_ns,"operation_ns":operation_ns,
            "phase_samples":phases.iter().map(|(phase,ns,work)|object!({"phase":phase,"wall_ns":ns.to_string(),"work":work})).collect::<Vec<_>>(),
            "sql_change_delta":store.connection.total_changes()-changes,"cpu_before":cpu_before,"cpu_after":cpu_after,"io_before":io_before,"io_after":io_after}));
        eprintln!(
            "partition_writer budget={budget} outcome={outcome} work={used} copy_entry={copy_entry:?} copies={copies}"
        );
    }
    fs::write(parent.join("observations.json"),serde_json::to_vec_pretty(&object!({"scope":"FRESH_PARTITION_WRITER_DIAGNOSTIC_NOT_QUALIFICATION","synthetic_builder_testimony":true,
        "limitations":["Actual declaration shape and sequence layout; synthetic process testimony is not exact public-worker cost.",
            "Headroom injects work only; stored original profile and JSON/document/query/write bounds stay unchanged.",
            "Instrumented single samples, not calibrated CPU, allocations, physical I/O or profile qualification.",
            "Commit wall time is observed after handoff; zero metered commit units does not mean zero commit cost."],
        "observations":observations})).unwrap()).unwrap();
}
