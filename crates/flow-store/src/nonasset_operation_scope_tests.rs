//! Public nonasset reads retain one inherited/native operation boundary.
use super::*;
use crate::test_scratch::Scratch;
use std::{path::PathBuf, time::Instant};

#[path = "workspace_summary_tests.rs"]
mod summary_tests;

fn profile() -> OperationalProfile {
    flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap()
}

fn fixture(p: &OperationalProfile) -> (Scratch, PathBuf, Value, Value) {
    let scratch = Scratch::new("nonasset-operation-scope");
    let root = scratch.path().join("workspace");
    initialize(&root, &event_id("command").unwrap(), p).unwrap();
    let mut store = Store::open(&root, p).unwrap();
    let payload = object!({
        "interpreter_identity":identity::content_id("fingerprint", &object!({"fixture":"nonasset scope"}), p.limits).unwrap(),
        "interpreter_digest":identity::blob_digest(b"nonasset scope interpreter"),"abi":"fixture-abi",
        "platform_profile_id":p.profile_id,"dependency_files":[],"editable_source_ids":[],
        "relevant_context_fields":[],"preparation":{"tag":"map","entries":{}},"closure_status":"OPAQUE_NONCACHEABLE"});
    let environment = object!({"schema_version":1,"record_type":"environment",
        "record_id":identity::content_id("environment", &payload, p.limits).unwrap(),"payload":payload});
    store
        .register_environment(&store.stamp(), &event_id("command").unwrap(), &environment)
        .unwrap();
    let policy = flow_model::execution_policy::record(p).unwrap();
    store
        .register_task_execution_policy(&store.stamp(), &event_id("command").unwrap(), &policy)
        .unwrap();
    (scratch, root, environment, policy)
}

fn resolve(store: &Store<'_>, environment: &Value) -> Result<Value, Error> {
    let payload = &environment["payload"];
    store.resolve_environment(
        environment["record_id"].as_str().unwrap(),
        payload["interpreter_identity"].as_str().unwrap(),
        payload["interpreter_digest"].as_str().unwrap(),
        payload["abi"].as_str().unwrap(),
    )
}

#[test]
fn public_nonasset_reads_start_an_operation_at_zero_work_without_an_outer_owner() {
    let p = profile();
    // Scoped effective limit, not an authored/qualified successor profile.
    let mut zero = profile();
    zero.payload["limits"]["parser_work"] = "0".into();
    let (_scratch, root, environment, policy) = fixture(&p);
    let mut store = Store::open(&root, &p).unwrap();
    let mut snapshot = Snapshot::open(&root, &p).unwrap();
    let header = state(&store.connection).unwrap();
    let writes = store.connection.total_changes();
    let reader_writes = snapshot.connection.total_changes();
    store.profile = &zero;
    snapshot.profile = &zero;
    let environment_result = resolve(&store, &environment);
    let policy_result =
        snapshot.inspect_policy(policy["record_id"].as_str().unwrap(), "TASK_EXECUTION");
    eprintln!(
        "public_nonasset_zero_work environment_success={} policy_success={}",
        environment_result.is_ok(),
        policy_result.is_ok()
    );
    assert_eq!(environment_result, Err(Error("RESOURCE_LIMIT")));
    assert_eq!(policy_result, Err(Error("RESOURCE_LIMIT")));
    assert_eq!(store.connection.total_changes(), writes);
    assert_eq!(snapshot.connection.total_changes(), reader_writes);
    assert_eq!(state(&store.connection).unwrap(), header);
    store.profile = &p;
    snapshot.profile = &p;
    assert_eq!(resolve(&store, &environment).unwrap(), environment);
    assert_eq!(
        snapshot
            .inspect_policy(policy["record_id"].as_str().unwrap(), "TASK_EXECUTION")
            .unwrap()["authorized"],
        false
    );
}

#[test]
fn public_environment_keeps_inherited_exact_short_and_expiry_refusals() {
    let p = profile();
    let mut exact = profile();
    let mut short = profile();
    let (_scratch, root, environment, _) = fixture(&p);
    let mut store = Store::open(&root, &p).unwrap();
    let c = &store.connection;
    let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
    let before = read_operation::remaining_work(c);
    assert_eq!(resolve(&store, &environment).unwrap(), environment);
    let used = before - read_operation::remaining_work(c);
    eprintln!(
        "public_environment_scope measured_work={used} exact={used} one_short={}",
        used - 1
    );
    operation.finish(c, Ok(())).unwrap();
    assert!(used > 0);
    exact.payload["limits"]["parser_work"] = used.to_string().into();
    short.payload["limits"]["parser_work"] = (used - 1).to_string().into();
    let writes = store.connection.total_changes();
    let header = state(&store.connection).unwrap();
    for (bounded, success) in [(&short, false), (&exact, true)] {
        store.profile = bounded;
        let c = &store.connection;
        let operation = read_operation::Operation::begin(c, bounded, Instant::now()).unwrap();
        let result = resolve(&store, &environment);
        if success {
            assert_eq!(result.as_ref().unwrap(), &environment);
            assert_eq!(operation.finish(c, result).unwrap(), environment);
        } else {
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
            assert_eq!(operation.finish(c, result), Err(Error("RESOURCE_LIMIT")));
        }
    }
    store.profile = &p;
    let c = &store.connection;
    let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
    read_operation::expire_after_native_phase(c, 1);
    let result = resolve(&store, &environment);
    assert_eq!(result, Err(Error("ARTIFACT_DEADLINE")));
    assert_eq!(operation.finish(c, result), Err(Error("ARTIFACT_DEADLINE")));
    assert_eq!(resolve(&store, &environment).unwrap(), environment);
    assert_eq!(store.connection.total_changes(), writes);
    assert_eq!(state(&store.connection).unwrap(), header);
}

#[test]
fn public_policy_keeps_inherited_exact_short_and_expiry_refusals() {
    let p = profile();
    let mut exact = profile();
    let mut short = profile();
    let (_scratch, root, _, policy) = fixture(&p);
    let store = Store::open(&root, &p).unwrap();
    let mut snapshot = Snapshot::open(&root, &p).unwrap();
    let id = policy["record_id"].as_str().unwrap();
    let c = &snapshot.connection;
    let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
    let before = read_operation::remaining_work(c);
    let expected = snapshot.inspect_policy(id, "TASK_EXECUTION").unwrap();
    let used = before - read_operation::remaining_work(c);
    eprintln!(
        "public_policy_scope measured_work={used} exact={used} one_short={}",
        used - 1
    );
    operation.finish(c, Ok(())).unwrap();
    assert!(used > 0);
    exact.payload["limits"]["parser_work"] = used.to_string().into();
    short.payload["limits"]["parser_work"] = (used - 1).to_string().into();
    let writes = snapshot.connection.total_changes();
    let writer_writes = store.connection.total_changes();
    let header = state(&store.connection).unwrap();
    for (bounded, success) in [(&short, false), (&exact, true)] {
        snapshot.profile = bounded;
        let c = &snapshot.connection;
        let operation = read_operation::Operation::begin(c, bounded, Instant::now()).unwrap();
        let result = snapshot.inspect_policy(id, "TASK_EXECUTION");
        if success {
            assert_eq!(result.as_ref().unwrap(), &expected);
            assert_eq!(operation.finish(c, result).unwrap(), expected);
        } else {
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
            assert_eq!(operation.finish(c, result), Err(Error("RESOURCE_LIMIT")));
        }
    }
    snapshot.profile = &p;
    let c = &snapshot.connection;
    let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
    read_operation::expire_after_native_phase(c, 1);
    let result = snapshot.inspect_policy(id, "TASK_EXECUTION");
    assert_eq!(result, Err(Error("ARTIFACT_DEADLINE")));
    assert_eq!(operation.finish(c, result), Err(Error("ARTIFACT_DEADLINE")));
    // Use a fresh Snapshot for standalone recovery after inherited expiry.
    let fresh = Snapshot::open(&root, &p).unwrap();
    assert_eq!(
        fresh.inspect_policy(id, "TASK_EXECUTION").unwrap(),
        expected
    );
    assert_eq!(snapshot.connection.total_changes(), writes);
    assert_eq!(store.connection.total_changes(), writer_writes);
    assert_eq!(state(&store.connection).unwrap(), header);
}

#[test]
fn public_policy_observes_snapshot_lifetime_after_early_argument_validation() {
    let p = profile();
    let (_scratch, root, _, policy) = fixture(&p);
    let mut snapshot = Snapshot::open(&root, &p).unwrap();
    snapshot.opened_at = crate::deadline_clock::now()
        .checked_sub(std::time::Duration::from_millis(
            p.limit("reader_lifetime_ms").unwrap() as u64 + 1,
        ))
        .unwrap();
    let writes = snapshot.connection.total_changes();
    assert_eq!(
        snapshot.inspect_policy("not-a-policy", "TASK_EXECUTION"),
        Err(Error("INVALID_POLICY_ID"))
    );
    let id = policy["record_id"].as_str().unwrap();
    assert_eq!(
        snapshot.inspect_policy(id, "unknown-role"),
        Err(Error("UNSUPPORTED_POLICY_ROLE"))
    );
    assert_eq!(
        snapshot.inspect_policy(id, "TASK_EXECUTION"),
        Err(Error("ARTIFACT_DEADLINE"))
    );
    assert_eq!(snapshot.connection.total_changes(), writes);
    let fresh = Snapshot::open(&root, &p).unwrap();
    assert_eq!(
        fresh.inspect_policy(id, "TASK_EXECUTION").unwrap()["authorized"],
        false
    );
}

#[test]
fn guarded_policy_inspection_retains_capture_genesis_and_role_statuses() {
    let p = profile();
    let (_scratch, root, _, execution) = fixture(&p);
    let mut store = Store::open(&root, &p).unwrap();
    let capture = flow_model::capture_policy::record(&p).unwrap();
    store
        .register_source_capture_policy(&store.stamp(), &event_id("command").unwrap(), &capture)
        .unwrap();
    let snapshot = Snapshot::open(&root, &p).unwrap();
    let genesis = snapshot.summary().unwrap()["genesis_policy_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let roles = [
        "TASK_EXECUTION",
        "PLAN_EXPIRY",
        "SOURCE_CAPTURE",
        "PUBLICATION",
        "TRUSTED_COMPILE",
        "PROFILE",
        "PERFORMANCE",
        "DISTRIBUTION",
    ];
    let writes = store.connection.total_changes();
    let reader_writes = snapshot.connection.total_changes();
    let header = state(&store.connection).unwrap();
    for (id, matching_role) in [
        (
            execution["record_id"].as_str().unwrap(),
            Some("TASK_EXECUTION"),
        ),
        (
            capture["record_id"].as_str().unwrap(),
            Some("SOURCE_CAPTURE"),
        ),
        (genesis.as_str(), None),
    ] {
        for role in roles {
            let result = snapshot.inspect_policy(id, role).unwrap();
            assert_eq!(result["policy_id"], id);
            assert_eq!(result["role"], role);
            assert_eq!(result["authorized"], false);
            let expected = if matching_role == Some(role) {
                "POLICY_PREREQUISITES_MATCHED"
            } else {
                "POLICY_ROLE_MISMATCH"
            };
            assert_eq!(result["status"], expected);
        }
    }
    let missing = format!("policy:sha256:{}", "a".repeat(64));
    assert_eq!(
        snapshot.inspect_policy(&missing, "SOURCE_CAPTURE").unwrap()["status"],
        "POLICY_NOT_FOUND"
    );
    assert_eq!(store.connection.total_changes(), writes);
    assert_eq!(snapshot.connection.total_changes(), reader_writes);
    assert_eq!(state(&store.connection).unwrap(), header);
}

#[test]
fn guarded_capture_policy_refuses_corrupt_content_receipt_and_birth_then_recovers() {
    let p = profile();
    let (_scratch, root, _, _) = fixture(&p);
    let mut store = Store::open(&root, &p).unwrap();
    let capture = flow_model::capture_policy::record(&p).unwrap();
    let id = capture["record_id"].as_str().unwrap();
    let intent = event_id("command").unwrap();
    let receipt = store
        .register_source_capture_policy(&store.stamp(), &intent, &capture)
        .unwrap();
    let sequence = receipt["committed_sequence"]
        .as_str()
        .unwrap()
        .parse::<i64>()
        .unwrap();
    let c = &store.connection;
    let content_digest: String = c
        .query_row(
            "SELECT body_digest FROM records WHERE record_id=?1",
            [id],
            |row| row.get(0),
        )
        .unwrap();
    let receipt_digest: String = c
        .query_row(
            "SELECT receipt_digest FROM intents WHERE intent_id=?1",
            [&intent],
            |row| row.get(0),
        )
        .unwrap();
    let original_kind: String = c
        .query_row(
            "SELECT kind FROM facts WHERE sequence=?1",
            [sequence],
            |row| row.get(0),
        )
        .unwrap();
    let wrong_digest = identity::blob_digest(b"different native bytes");
    for fault in ["content", "receipt", "birth"] {
        match fault {
            "content" => {
                c.execute(
                    "UPDATE records SET body_digest=?2 WHERE record_id=?1",
                    params![id, wrong_digest],
                )
                .unwrap();
            }
            "receipt" => {
                c.execute(
                    "UPDATE intents SET receipt_digest=?2 WHERE intent_id=?1",
                    params![intent, wrong_digest],
                )
                .unwrap();
            }
            "birth" => {
                c.execute(
                    "UPDATE facts SET kind='ENVIRONMENT_REGISTERED' WHERE sequence=?1",
                    [sequence],
                )
                .unwrap();
            }
            _ => unreachable!(),
        }
        let header = state(c).unwrap();
        let writes = c.total_changes();
        // Fresh snapshots observe each deliberate fault without resuming any
        // owner or using an old snapshot's coherent pre-corruption image.
        let snapshot = Snapshot::open(&root, &p).unwrap();
        let reader_writes = snapshot.connection.total_changes();
        assert_eq!(
            snapshot.inspect_policy(id, "SOURCE_CAPTURE"),
            Err(Error("CORRUPT_STORE")),
            "{fault}"
        );
        assert_eq!(snapshot.connection.total_changes(), reader_writes);
        assert_eq!(c.total_changes(), writes);
        assert_eq!(state(c).unwrap(), header);
        drop(snapshot);
        match fault {
            "content" => {
                c.execute(
                    "UPDATE records SET body_digest=?2 WHERE record_id=?1",
                    params![id, content_digest],
                )
                .unwrap();
            }
            "receipt" => {
                c.execute(
                    "UPDATE intents SET receipt_digest=?2 WHERE intent_id=?1",
                    params![intent, receipt_digest],
                )
                .unwrap();
            }
            "birth" => {
                c.execute(
                    "UPDATE facts SET kind=?2 WHERE sequence=?1",
                    params![sequence, original_kind],
                )
                .unwrap();
            }
            _ => unreachable!(),
        }
        let snapshot = Snapshot::open(&root, &p).unwrap();
        let repaired_writes = c.total_changes();
        let result = snapshot.inspect_policy(id, "SOURCE_CAPTURE").unwrap();
        assert_eq!(result["status"], "POLICY_PREREQUISITES_MATCHED");
        assert_eq!(result["authorized"], false);
        assert_eq!(c.total_changes(), repaired_writes);
        assert_eq!(snapshot.connection.total_changes(), 0);
        assert_eq!(state(c).unwrap(), header);
    }
}

#[test]
fn policy_inspection_missing_at_old_cut_is_not_context_read_admission() {
    let p = profile();
    let (_scratch, root, _, _) = fixture(&p);
    let mut store = Store::open(&root, &p).unwrap();
    let snapshot = Snapshot::open(&root, &p).unwrap();
    let summary = snapshot.summary().unwrap();
    let old_cut = snapshot.cut;
    drop(snapshot);
    let capture = flow_model::capture_policy::record(&p).unwrap();
    let id = capture["record_id"].as_str().unwrap();
    store
        .register_source_capture_policy(&store.stamp(), &event_id("command").unwrap(), &capture)
        .unwrap();
    let c = &store.connection;
    let writes = c.total_changes();
    let header = state(c).unwrap();
    // Both helpers see the current database but receive the same historical cut.
    // This is a native helper distinction, not a public Snapshot reconstruction.
    let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
    let missing = policies::inspect(
        c,
        &p,
        old_cut,
        id,
        "SOURCE_CAPTURE",
        &summary["genesis_policy_id"],
    )
    .unwrap();
    assert_eq!(missing["status"], "POLICY_NOT_FOUND");
    assert_eq!(missing["authorized"], false);
    assert_eq!(
        read(c, &p, &store.stamp(), old_cut, id, Kind::CapturePolicy).unwrap_err(),
        Error("CONTEXT_NOT_AT_CUT")
    );
    operation.finish(c, Ok(())).unwrap();
    assert_eq!(c.total_changes(), writes);
    assert_eq!(state(c).unwrap(), header);
}

#[test]
fn public_summary_build_report_queries_its_existing_connection_and_recovers() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
    let p = profile();
    let (_scratch, root, _, _) = fixture(&p);
    let snapshot = Snapshot::open(&root, &p).unwrap();
    let expected_engine = sqlite::preflight().unwrap().as_json();
    let writes = snapshot.connection.total_changes();
    snapshot
        .connection
        .authorizer(Some(|context: AuthContext<'_>| {
            if matches!(
                context.action,
                AuthAction::Function {
                    function_name: "sqlite_version"
                }
            ) {
                Authorization::Deny
            } else {
                Authorization::Allow
            }
        }))
        .unwrap();
    let observation = sqlite::build_diagnostics::Observation::arm();
    assert_eq!(snapshot.summary(), Err(Error("STORAGE_IO")));
    let failed = observation.as_json();
    assert_eq!(failed["preflight_calls"], 1);
    assert_eq!(failed["preflight_in_memory_connections"], 0);
    assert_eq!(failed["fresh_preflight_observations"], 0);
    assert_eq!(failed["verified_preflight_observations"], 0);
    drop(observation);
    snapshot
        .connection
        .authorizer(None::<fn(AuthContext<'_>) -> Authorization>)
        .unwrap();
    let observation = sqlite::build_diagnostics::Observation::arm();
    let result = snapshot.summary().unwrap();
    assert_eq!(result["engine"], expected_engine);
    assert_eq!(result["read_cut"], snapshot.cut.to_string());
    let repaired = observation.as_json();
    assert_eq!(repaired["preflight_calls"], 1);
    assert_eq!(repaired["preflight_in_memory_connections"], 0);
    assert_eq!(repaired["fresh_preflight_observations"], 1);
    assert_eq!(repaired["verified_preflight_observations"], 1);
    assert_eq!(snapshot.connection.total_changes(), writes);
}
