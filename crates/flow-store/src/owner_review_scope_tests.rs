//! Fresh-owned diagnostic review; inactive history supplies shape, not authority.
use super::*;
use crate::test_scratch::Scratch;

fn missing_plan(p: &OperationalProfile) -> (Scratch, Store<'_>, Value, Value) {
    let (_history_scratch, _, history, _) = fixture();
    let reader = Snapshot::open(&history, p).unwrap();
    let raw: Vec<u8> = reader
        .connection
        .query_row(
            "SELECT canonical_body FROM records WHERE domain='plan' ORDER BY record_id LIMIT 1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let mut payload = json::parse(&raw, p.limits).unwrap();
    let raw: Vec<u8> = reader
        .connection
        .query_row(
            "SELECT canonical_body FROM records WHERE record_id=?1",
            [payload["environment_id"].as_str().unwrap()],
            |row| row.get(0),
        )
        .unwrap();
    let environment = json::parse(&raw, p.limits).unwrap();
    drop(reader);
    let scratch = Scratch::new("owner-review-query");
    let root = scratch.path().join("workspace");
    initialize(&root, &event_id("command").unwrap(), p).unwrap();
    let store = Store::open(&root, p).unwrap();
    let current = state(&store.connection).unwrap();
    for field in ["workspace_id", "incarnation", "profile_id"] {
        payload[field] = current[field].clone();
    }
    payload["baseline_acceptance_event"] = current["head_acceptance"].clone();
    let id = identity::content_id("plan", &payload, p.limits).unwrap();
    let plan = object!({"schema_version":1,"record_type":"plan","record_id":id,"payload":payload});
    flow_model::plan::validate(&plan, p.limits).unwrap();
    // References copied for shape are intentionally unregistered in the fresh
    // workspace. No admission or worker can follow from this diagnostic call.
    assert_eq!(
        store
            .connection
            .query_row(
                "SELECT count(*) FROM records WHERE domain='definition'",
                [],
                |row| row.get::<_, i64>(0)
            )
            .unwrap(),
        0
    );
    (scratch, store, plan, environment)
}

fn review(store: &Store<'_>, plan: &Value, environment: &Value) -> Result<Value, Error> {
    store.review_plan_admission(
        &store.stamp(),
        plan,
        environment["interpreter_identity"].as_str().unwrap(),
        environment["interpreter_digest"].as_str().unwrap(),
        environment["abi"].as_str().unwrap(),
    )
}

#[test]
fn owner_review_prefix_returns_raw_inherited_resource_refusal() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let (_scratch, store, plan, environment) = missing_plan(&p);
    let c = &store.connection;
    let before = image(c);
    let changes = c.total_changes();
    let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
    let start = read_operation::remaining_work(c);
    read_operation::step(c, start - 1).unwrap();
    let result = review(&store, &plan, &environment);
    eprintln!("owner_review_prefix_one_work={result:?}");
    assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
    assert_eq!(operation.finish(c, result), Err(Error("RESOURCE_LIMIT")));
    assert_eq!(image(c), before);
    assert_eq!(c.total_changes(), changes);
}

#[test]
fn owner_review_inspection_shares_parent_remaining_work() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let (_scratch, store, plan, environment) = missing_plan(&p);
    let c = &store.connection;
    let before = image(c);
    let changes = c.total_changes();
    let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
    let start = read_operation::remaining_work(c);
    assert_eq!(stamp(c).unwrap(), store.stamp());
    let used = start - read_operation::remaining_work(c);
    operation.finish(c, Ok(())).unwrap();
    assert!(used > 0 && used < start);
    let expected = review(&store, &plan, &environment).unwrap_err();
    assert_ne!(expected, Error("RESOURCE_LIMIT"));
    // One extra unit after the actual writer-prefix SQL must not grant a fresh
    // independent inspection allowance on another connection.
    let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
    read_operation::step(c, start - used - 1).unwrap();
    let result = review(&store, &plan, &environment);
    eprintln!(
        "owner_review_inspection writer_observed_work={used} bounded_result={result:?} wide_error={expected:?}"
    );
    assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
    assert_eq!(operation.finish(c, result), Err(Error("RESOURCE_LIMIT")));
    assert_eq!(image(c), before);
    assert_eq!(c.total_changes(), changes);
}

#[test]
fn owner_review_missing_query_keeps_exact_short_and_expired_parent() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let (_scratch, store, plan, environment) = missing_plan(&p);
    let c = &store.connection;
    let before = image(c);
    let changes = c.total_changes();
    let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
    let start = read_operation::remaining_work(c);
    let expected = review(&store, &plan, &environment).unwrap_err();
    assert_eq!(expected, Error("DEFINITION_NOT_FOUND"));
    let used = start - read_operation::remaining_work(c);
    assert_eq!(operation.finish::<Value>(c, Err(expected)), Err(expected));
    assert!(used > 0 && used < start);
    for allowed in [0, used - 1, used] {
        let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
        read_operation::step(c, start - allowed).unwrap();
        let result = review(&store, &plan, &environment);
        let error = if allowed == used {
            expected
        } else {
            Error("RESOURCE_LIMIT")
        };
        assert_eq!(result, Err(error));
        assert_eq!(operation.finish(c, result), Err(error));
    }
    let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
    crate::deadline_clock::elapse(std::time::Duration::from_millis(
        p.limit("reader_lifetime_ms").unwrap() as u64 + 1,
    ));
    let result = review(&store, &plan, &environment);
    assert_eq!(result, Err(Error("ARTIFACT_DEADLINE")));
    assert_eq!(operation.finish(c, result), Err(Error("ARTIFACT_DEADLINE")));
    crate::deadline_clock::resume();
    assert_eq!(review(&store, &plan, &environment), Err(expected));
    assert_eq!(image(c), before);
    assert_eq!(c.total_changes(), changes);
    eprintln!(
        "owner_review_missing_query exact_work={used} one_short={} expired_parent_refused=true recovery=true",
        used - 1
    );
}

#[test]
fn owner_review_rechecks_workspace_directory_before_inspection() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let (_scratch, store, plan, environment) = missing_plan(&p);
    let root = store.root.path(".");
    let before = image(&store.connection);
    let changes = store.connection.total_changes();
    fs::set_permissions(&root, fs::Permissions::from_mode(0o755)).unwrap();
    let result = review(&store, &plan, &environment);
    // Restore even on a failing red assertion; this fresh fixture is retained.
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).unwrap();
    eprintln!("owner_review_changed_directory_mode={result:?}");
    assert_eq!(result, Err(Error("UNSAFE_WORKSPACE_PATH")));
    assert_eq!(
        review(&store, &plan, &environment),
        Err(Error("DEFINITION_NOT_FOUND"))
    );
    assert_eq!(image(&store.connection), before);
    assert_eq!(store.connection.total_changes(), changes);
}

#[test]
fn owner_review_rechecks_held_content_guard_identity() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let (_scratch, store, plan, environment) = missing_plan(&p);
    let named = store.root.path("retention.lock");
    let saved = store.root.path("retention-test-saved.lock");
    let before = image(&store.connection);
    let changes = store.connection.total_changes();
    // Deliberate fresh-fixture fault only. Preserve the actual held lock file
    // and restore it before assertions; never replace a retained user's lock.
    fs::rename(&named, &saved).unwrap();
    fs::write(&named, b"").unwrap();
    fs::set_permissions(&named, fs::Permissions::from_mode(0o600)).unwrap();
    let result = review(&store, &plan, &environment);
    fs::remove_file(&named).unwrap();
    fs::rename(&saved, &named).unwrap();
    assert_eq!(result, Err(Error("CONTENT_GUARD_LOST")));
    assert_eq!(
        review(&store, &plan, &environment),
        Err(Error("DEFINITION_NOT_FOUND"))
    );
    assert_eq!(image(&store.connection), before);
    assert_eq!(store.connection.total_changes(), changes);
}
