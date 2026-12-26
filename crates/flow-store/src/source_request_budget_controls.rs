//! Scoped inherited-budget controls for child-request metadata, not a general
//! reader audit or execution permission. All comparisons retain the native cut.
use super::*;

#[test]
fn source_request_warm_work_response_and_deadline_bounds_preserve_catalog() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let _clock = crate::workspace::invocation_budgets::frozen_clock::freeze();
    let (_scratch, store, source, _, _) = fresh(&p);
    let before = catalog(&store.connection);
    let operation =
        read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
    let expected = store.source_workflow_request(&source).unwrap();
    let remaining = read_operation::remaining_work(&store.connection);
    assert_eq!(store.source_workflow_request(&source).unwrap(), expected);
    let work = remaining - read_operation::remaining_work(&store.connection);
    assert!(
        work > 0,
        "warm proofs cannot make option copying/validation free"
    );
    operation.finish(&store.connection, Ok(())).unwrap();
    for (available, succeeds) in [(work - 1, false), (work, true)] {
        let operation =
            read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
        assert_eq!(store.source_workflow_request(&source).unwrap(), expected);
        let remaining = read_operation::remaining_work(&store.connection);
        read_operation::step(&store.connection, remaining - available).unwrap();
        let result = store.source_workflow_request(&source);
        let result = operation.finish(&store.connection, result);
        if succeeds {
            assert_eq!(result.unwrap(), expected);
        } else {
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
        }
        assert_eq!(catalog(&store.connection), before);
    }
    let bytes = canonical(&expected, &p).unwrap().len();
    for (available, succeeds) in [(bytes - 1, false), (bytes, true)] {
        let operation =
            read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
        store.source_workflow_request(&source).unwrap();
        let mut bounded = p.clone();
        bounded.query_bytes = available;
        let result = workflow_request(&store.connection, &bounded, &source);
        let result = operation.finish(&store.connection, result);
        if succeeds {
            assert_eq!(result.unwrap(), expected);
        } else {
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
        }
        assert_eq!(catalog(&store.connection), before);
    }
    let mut expiring = p.clone();
    expiring.payload["limits"]["reader_lifetime_ms"] = object!("100");
    let operation =
        read_operation::Operation::begin(&store.connection, &expiring, Instant::now()).unwrap();
    store.source_workflow_request(&source).unwrap();
    read_operation::expire_after_native_phase(&store.connection, 1);
    let result = store.source_workflow_request(&source);
    assert_eq!(
        operation.finish(&store.connection, result),
        Err(Error("ARTIFACT_DEADLINE"))
    );
    assert_eq!(catalog(&store.connection), before);
    assert_eq!(store.source_workflow_request(&source).unwrap(), expected);
    eprintln!(
        "source_request_warm_exact_work={work} exact_response_bytes={bytes} inherited_deadline_refused=true"
    );
}
