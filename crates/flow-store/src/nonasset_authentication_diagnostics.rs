//! Complete instrumented public/native lifecycles, not calibrated resource weights.
use super::*;
use std::{fs, os::unix::fs::PermissionsExt, path::PathBuf, time::Instant};

struct Case {
    name: String,
    record: Value,
    kind: Kind,
    policy_role: Option<&'static str>,
}

fn record(domain: &str, payload: Value, p: &OperationalProfile) -> Value {
    object!({"schema_version":1,"record_type":domain,
        "record_id":identity::content_id(domain, &payload, p.limits).unwrap(),"payload":payload})
}

fn environment(files: usize, padding: usize, p: &OperationalProfile) -> Case {
    let dependencies: Vec<_> = (0..files)
        .map(|index| {
            object!({
                "path":format!("diagnostic/dependency-{index:03}"),
                "digest":identity::blob_digest(format!("dependency-{index}").as_bytes()),
                "size_bytes":index.to_string(),"role":"TRUSTED_BOOTSTRAP"
            })
        })
        .collect();
    let payload = object!({
        "interpreter_identity":identity::content_id("fingerprint", &object!({"fixture":"passive nonasset diagnostic"}), p.limits).unwrap(),
        "interpreter_digest":identity::blob_digest(b"passive diagnostic interpreter"),
        "abi":format!("diagnostic-{}", "x".repeat(padding)),
        "platform_profile_id":p.profile_id,"dependency_files":dependencies,
        "editable_source_ids":[],"relevant_context_fields":[],
        "preparation":{"tag":"map","entries":{}},"closure_status":"OPAQUE_NONCACHEABLE"
    });
    Case {
        name: format!("environment-{files}-{padding}"),
        record: record("environment", payload, p),
        kind: Kind::Environment,
        policy_role: None,
    }
}

fn value_nodes(value: &Value) -> usize {
    1 + match value {
        Value::Array(values) => values.iter().map(value_nodes).sum(),
        Value::Object(values) => values.values().map(value_nodes).sum(),
        _ => 0,
    }
}

fn public_read(store: &Store<'_>, snapshot: &Snapshot<'_>, case: &Case) -> Result<Value, Error> {
    let id = case.record["record_id"].as_str().unwrap();
    if let Some(role) = case.policy_role {
        snapshot.inspect_policy(id, role)
    } else {
        let payload = &case.record["payload"];
        store.resolve_environment(
            id,
            payload["interpreter_identity"].as_str().unwrap(),
            payload["interpreter_digest"].as_str().unwrap(),
            payload["abi"].as_str().unwrap(),
        )
    }
}

fn sample(
    store: &Store<'_>,
    snapshot: &Snapshot<'_>,
    case: &Case,
    cut: i64,
    mode: &str,
    expected_engine: &Value,
) -> Value {
    let context_only = mode.starts_with("context_");
    let summary_report = mode == "summary_public";
    let inherited = !matches!(mode, "public_without_outer" | "summary_public");
    let calls = if mode.ends_with("twice") { 2 } else { 1 };
    let c = if summary_report {
        &snapshot.connection
    } else if context_only || case.policy_role.is_none() {
        &store.connection
    } else {
        &snapshot.connection
    };
    let p = store.profile;
    let owner = store.stamp();
    let id = case.record["record_id"].as_str().unwrap();
    let cycle = Instant::now();
    let started = Instant::now();
    let operation =
        inherited.then(|| read_operation::Operation::begin(c, p, Instant::now()).unwrap());
    let begin_ns = started.elapsed().as_nanos();
    let budget = inherited.then(|| read_operation::remaining_work(c));
    let mut intervals = Vec::new();
    let mut previous_work = 0;
    for _ in 0..calls {
        let build_observation = sqlite::build_diagnostics::Observation::arm();
        let started = Instant::now();
        if context_only {
            let returned = read(c, p, &owner, cut, id, case.kind).unwrap();
            let call_ns = started.elapsed().as_nanos();
            let build = build_observation.as_json();
            drop(build_observation);
            let work = budget.unwrap() - read_operation::remaining_work(c);
            assert_eq!(&*returned, &case.record);
            let drop_started = Instant::now();
            drop(returned);
            intervals.push(object!({"call_ns":call_ns.to_string(),"return_drop_ns":drop_started.elapsed().as_nanos().to_string(),
                "outer_work":work-previous_work,"sqlite_build":build}));
            previous_work = work;
        } else {
            let returned = if summary_report {
                snapshot.summary()
            } else {
                public_read(store, snapshot, case)
            }
            .unwrap();
            let call_ns = started.elapsed().as_nanos();
            let build = build_observation.as_json();
            drop(build_observation);
            let work = budget.map(|budget| budget - read_operation::remaining_work(c));
            if summary_report {
                assert_eq!(returned["engine"], *expected_engine);
                assert_eq!(returned["read_cut"], cut.to_string());
            } else if case.policy_role.is_some() {
                assert_eq!(returned["policy_id"], id);
                assert_eq!(returned["status"], "POLICY_PREREQUISITES_MATCHED");
                assert_eq!(returned["authorized"], false);
            } else {
                assert_eq!(returned, case.record);
            }
            let drop_started = Instant::now();
            drop(returned);
            intervals.push(object!({"call_ns":call_ns.to_string(),"return_drop_ns":drop_started.elapsed().as_nanos().to_string(),
                "outer_work":work.map(|work| work-previous_work),"sqlite_build":build}));
            previous_work = work.unwrap_or(0);
        }
    }
    let retained = inherited.then(|| read_operation::retained_cache(c));
    let started = Instant::now();
    if let Some(operation) = operation {
        operation.finish(c, Ok(())).unwrap();
    }
    let finish_ns = started.elapsed().as_nanos();
    object!({"mode":mode,"operation_begin_ns":begin_ns.to_string(),"calls":intervals,
        "outer_work":budget.map(|_| previous_work),"retained_cache_rows_and_wire_bytes":retained,
        "operation_finish_and_drop_ns":finish_ns.to_string(),
        "instrumented_cycle_ns_including_assertions":cycle.elapsed().as_nanos().to_string()})
}

#[test]
#[ignore = "heterogeneous complete-path accounting diagnostic, not capacity or allocator qualification"]
fn diagnose_nonasset_complete_authentication_paths() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let parent = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target")
        .canonicalize()
        .unwrap();
    let out = parent.join(format!(
        "nonasset-authentication-dimensions-{}",
        event_id("command").unwrap()
    ));
    fs::create_dir(&out).unwrap();
    fs::set_permissions(&out, fs::Permissions::from_mode(0o700)).unwrap();
    eprintln!(
        "nonasset_authentication_dimensions_directory={}",
        out.display()
    );
    let mut cases: Vec<_> = [(0, 8), (0, 1024), (8, 8), (32, 8)]
        .into_iter()
        .map(|(files, padding)| environment(files, padding, &p))
        .collect();
    cases.push(Case {
        name: "execution-policy".into(),
        record: flow_model::execution_policy::record(&p).unwrap(),
        kind: Kind::ExecutionPolicy,
        policy_role: Some("TASK_EXECUTION"),
    });
    cases.push(Case {
        name: "capture-policy".into(),
        record: flow_model::capture_policy::record(&p).unwrap(),
        kind: Kind::CapturePolicy,
        policy_role: Some("SOURCE_CAPTURE"),
    });
    let mut measurements = Vec::new();
    let expected_engine = sqlite::preflight().unwrap().as_json();
    for case in cases {
        let root = out.join(&case.name);
        initialize(&root, &event_id("command").unwrap(), &p).unwrap();
        let mut store = Store::open(&root, &p).unwrap();
        let owner = store.stamp();
        let intent = event_id("command").unwrap();
        match case.kind {
            Kind::Environment => store.register_environment(&owner, &intent, &case.record),
            Kind::ExecutionPolicy => {
                store.register_task_execution_policy(&owner, &intent, &case.record)
            }
            Kind::CapturePolicy => {
                store.register_source_capture_policy(&owner, &intent, &case.record)
            }
            _ => unreachable!(),
        }
        .unwrap();
        let wire = canonical(&case.record["payload"], &p).unwrap();
        fs::write(out.join(format!("{}-payload.json", case.name)), &wire).unwrap();
        for history in [0, 64] {
            for index in 0..history {
                let extra = flow_model::asset::AssetPayload::parse(
                    "asset_key",
                    &object!({
                    "namespace":"nonasset-history","path":[format!("record-{index:03}")]}),
                    p.limits,
                )
                .unwrap()
                .record(p.limits)
                .unwrap();
                store
                    .register_asset_record(&owner, &event_id("command").unwrap(), &extra)
                    .unwrap();
            }
            let header = state(&store.connection).unwrap();
            let cut = header["last_sequence"].as_str().unwrap().parse().unwrap();
            let backup = out.join(format!("{}-{history}.sqlite", case.name));
            store
                .connection
                .backup(rusqlite::MAIN_DB, &backup, None)
                .unwrap();
            let snapshot = Snapshot::open(&root, &p).unwrap();
            let writes = store.connection.total_changes();
            let snapshot_writes = snapshot.connection.total_changes();
            let io_before = fs::read_to_string("/proc/self/io").unwrap();
            let status_before = fs::read_to_string("/proc/self/status").unwrap();
            let cpu_before = fs::read_to_string("/proc/self/stat").unwrap();
            let modes = [
                "public_without_outer",
                "public_cold",
                "public_twice",
                "context_cold",
                "context_twice",
                "summary_public",
            ];
            let mut samples = Vec::new();
            for round in 0..4 {
                for offset in 0..modes.len() {
                    samples.push(sample(
                        &store,
                        &snapshot,
                        &case,
                        cut,
                        modes[(round + offset) % modes.len()],
                        &expected_engine,
                    ));
                }
            }
            assert_eq!(store.connection.total_changes(), writes);
            assert_eq!(snapshot.connection.total_changes(), snapshot_writes);
            assert_eq!(state(&store.connection).unwrap(), header);
            measurements.push(object!({"name":case.name,"history":history,"record_id":case.record["record_id"],
                "payload_bytes":wire.len(),"payload_nodes":value_nodes(&case.record["payload"]),
                "payload_sha256":identity::blob_digest(&wire),"input_backup":backup.file_name().unwrap().to_str().unwrap(),
                "input_backup_sha256":identity::blob_digest(&fs::read(&backup).unwrap()),"samples":samples,
                "process_io_before":io_before,"process_io_after":fs::read_to_string("/proc/self/io").unwrap(),
                "process_status_before":status_before,"process_status_after":fs::read_to_string("/proc/self/status").unwrap(),
                "process_stat_before":cpu_before,"process_stat_after":fs::read_to_string("/proc/self/stat").unwrap()}));
        }
    }
    fs::write(out.join("measurements.json"), serde_json::to_vec_pretty(&object!({
        "scope":"NONASSET_COMPLETE_PATH_DIAGNOSTIC_NOT_QUALIFICATION","original_parser_work":p.limit("parser_work").unwrap(),
        "cases":measurements,"limitations":[
            "No workers, interpreter or dependency files execute; passive OPAQUE environment observations authorize no execution/reuse.",
            "Outer-work null means no outer meter was observed, not zero work or a measured absence of every internal operation.",
            "Context-only mode omits public selection/inspection/owned-return assembly; do not substitute it for public cost.",
            "Call intervals exclude assertion and return destruction; separate drop and begin/finish intervals are retained.",
            "Instrumented cycle includes comparisons and measurement overhead, excludes Store/Snapshot open and fixture writes.",
            "Operation finish consumes its owner/cache; public no-outer mode creates no diagnostic operation.",
            "Proof-cache coldness is not SQLite/OS coldness; order rotates but OS warmth is uncontrolled.",
            "Raw process stat/status/io counters are coarse shared-process diagnostics, not allocator traffic, peak heap, calibrated CPU or physical I/O bounds.",
            "SQLite build attribution is scoped to preflight calls during native call intervals; it is not a count of all SQLite connections or fixture opening work.",
            "Preflight elapsed intervals include its temporary connection destruction and probe overhead, not isolated CPU or allocator measurements.",
            "The elapsed field includes any owned temporary connection destruction; an existing borrowed metadata connection is not destroyed by its build observation.",
            "Retained wire bytes/rows are not retained heap; four repetitions are not latency-tail or capacity qualification.",
            "Public inherited modes add a diagnostic outer operation, not a change to public default semantics.",
            "summary_public is an additional standalone public report mode, not paired with the preceding five-mode diagnostic; compare old modes by name, not rotated position.",
            "Original profile/guards/charges remain; no headroom injection or resource-profile approval."
        ]})).unwrap()).unwrap();
}
