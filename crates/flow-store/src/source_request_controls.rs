//! Independent expected metadata and lifecycle controls. Process testimony is
//! synthetic; the physical SOURCE journeys remain in the public suites.
use super::*;

#[test]
fn source_request_has_independent_budget_and_selection_oracle() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    // Reuse/partitions are deliberately absent: version-two invocation policy
    // forbids them. The separate nonbudget control covers valid reuse forwarding.
    let extra = object!({"targets":[{"task_path":"unit","output_name":"result"}]});
    let _clock = crate::workspace::invocation_budgets::frozen_clock::freeze();
    let (_scratch, store, source, children, built) = fresh_with_arguments(&p, Some(&extra), true);
    let policy = object!({"version":2,"clock_kind":"LINUX_BOOTTIME_TIME_NAMESPACE_CS:2",
        "recovery":"QUIESCENT_NEVER_ADMITTED:1","maximum_segments":"3",
        "overall_deadline_ms":"30000","segment_deadline_ms":"9000"});
    assert_eq!(source["arguments"]["invocation_policy"], policy);
    let expected = object!({"schema_version":1,"command_id":children["workflow"],
        "workspace":source["workspace"],"operation":"run_workflow",
        "arguments":{"construction_id":children["construction"],"construction_request_digest":built["request_digest"],
            "targets":[{"task_path":"unit","output_name":"result"}],"invocation_policy":policy},
        "profile_id":p.profile_id,"trust_grants":[],"expected_incarnation":source["expected_incarnation"]});
    flow_model::workflow::validate_request(&expected, &p).unwrap();
    let before = catalog(&store.connection);
    let writes = store.connection.total_changes();
    for _ in 0..2 {
        assert_eq!(store.source_workflow_request(&source).unwrap(), expected);
    }
    assert_eq!(store.connection.total_changes(), writes);
    assert_eq!(catalog(&store.connection), before);
}

#[test]
fn source_request_metadata_after_selection_rejection_cannot_create_child() {
    let (_scratch, p, path, manifest) = fixture();
    let mut store = Store::open(&path, &p).unwrap();
    let extra = object!({"targets":[{"task_path":"missing","output_name":null}]});
    let (source, children, built) =
        prepare_live_source_construction(&mut store, &p, &manifest, "run", None, Some(&extra));
    let expected = object!({"schema_version":1,"command_id":children["workflow"],
        "workspace":source["workspace"],"operation":"run_workflow",
        "arguments":{"construction_id":children["construction"],"construction_request_digest":built["request_digest"],
            "targets":[{"task_path":"missing","output_name":null}]},
        "profile_id":p.profile_id,"trust_grants":[],"expected_incarnation":source["expected_incarnation"]});
    assert_eq!(store.source_workflow_request(&source).unwrap(), expected);
    let rejected = store
        .reject_source_selection(source["command_id"].as_str().unwrap())
        .unwrap();
    assert_eq!(rejected["source_status"], "REJECTED");
    let before = catalog(&store.connection);
    let writes = store.connection.total_changes();
    assert_eq!(store.source_workflow_request(&source).unwrap(), expected);
    assert_eq!(
        store.begin_workflow(
            &expected,
            &event_id("run").unwrap(),
            &object!({"unit":event_id("command").unwrap()})
        ),
        Err(Error("SOURCE_SELECTION_REJECTED"))
    );
    assert_eq!(store.connection.total_changes(), writes);
    assert_eq!(catalog(&store.connection), before);
    assert_eq!(store.source_outcome(&source).unwrap(), Some(rejected));
    assert_eq!(catalog(&store.connection), before);
}

#[test]
fn source_request_metadata_under_successor_does_not_grant_original_owner_permission() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let _clock = crate::workspace::invocation_budgets::frozen_clock::freeze();
    let (_scratch, mut store, source, children, built) = fresh(&p);
    let expected = object!({"schema_version":1,"command_id":children["workflow"],
        "workspace":source["workspace"],"operation":"run_workflow",
        "arguments":{"construction_id":children["construction"],"construction_request_digest":built["request_digest"],
            "invocation_policy":{"version":2,"clock_kind":"LINUX_BOOTTIME_TIME_NAMESPACE_CS:2",
                "recovery":"QUIESCENT_NEVER_ADMITTED:1","maximum_segments":"3",
                "overall_deadline_ms":"30000","segment_deadline_ms":"9000"}},
        "profile_id":p.profile_id,"trust_grants":[],"expected_incarnation":source["expected_incarnation"]});
    let producer = store.stamp();
    let successor = acquire(&mut store, &p, &source, false).unwrap();
    assert_eq!(successor.generation, producer.generation + 1);
    let before = catalog(&store.connection);
    let writes = store.connection.total_changes();
    assert_eq!(
        store.source_workflow_request(&source),
        Err(Error("STALE_OWNER"))
    );
    store.stamp = successor;
    assert_eq!(store.source_workflow_request(&source).unwrap(), expected);
    // The child already exists, so invoke the exact original-owner gate rather
    // than mistake WORKFLOW_ALREADY_RECORDED for ownership refusal.
    assert_eq!(
        verify_workflow_parent(&store.connection, &p, &expected, Some(&store.stamp())),
        Err(Error("SOURCE_RECOVERY_REQUIRED"))
    );
    assert_eq!(
        store.finish_source_command(source["command_id"].as_str().unwrap()),
        Err(Error("STALE_OWNER"))
    );
    assert_eq!(
        store.recovered_source_workflow_request(&source).unwrap(),
        expected
    );
    assert!(store.workflow_execution_resumed(&expected).unwrap());
    store.review_workflow(&expected).unwrap();
    assert_eq!(store.connection.total_changes(), writes);
    assert_eq!(catalog(&store.connection), before);
}
