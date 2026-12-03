use super::*;
use crate::test_scratch::Scratch;

#[test]
#[ignore = "requires RF_NAMED_ORIGIN_FIXTURE from the real workspace fixture exporter"]
fn named_origin_replay_rolls_back_and_requires_both_pins_without_claim_authority() {
    let root = std::path::PathBuf::from(std::env::var_os("RF_NAMED_ORIGIN_FIXTURE").unwrap());
    let profile = flow_model::profile::parse(
        include_bytes!("../../../../../profiles/candidates/builder-linux-dx008.json"),
        true,
    )
    .unwrap();
    let fixture: serde_json::Value =
        serde_json::from_slice(&std::fs::read(root.join("port-origin-test.json")).unwrap())
            .unwrap();
    let origin = crate::Snapshot::open(&root, &profile)
        .unwrap()
        .read_admitted_port_origin(
            fixture["command"].as_str().unwrap(),
            fixture["binding"].as_str().unwrap(),
        )
        .unwrap();
    let source = fixture["source"].as_str().unwrap();
    let edge = NamedEdge {
        producer: "up",
        consumer: "down",
        parameter: "payload",
        slot: "right",
    };
    let (revision, declaration, _) = named_identity(&origin, source, &edge).unwrap();
    let make = |revision: &str| {
        let owner = TaskOwner::new(
            &format!("definition:{revision}"),
            edge.producer,
            NAMED_LIMITS,
        )
        .unwrap();
        let contract =
            NamedReturnContract::new(owner, declaration.slots.clone().into_iter().collect())
                .unwrap();
        let producer = local_invocation(edge.producer, revision, contract.digest());
        let input =
            LocalNamedInput::new(edge.parameter, &producer.id, &contract, edge.slot).unwrap();
        let mut consumer = local_invocation(edge.consumer, revision, output_contract());
        consumer.inputs = input.digest();
        (producer, contract, consumer, input)
    };
    let (producer, contract, consumer, input) = make(&revision);
    let tuple = (&origin, source, &producer, &contract, &consumer, &input);

    let scratch = Scratch::in_dir(root.parent().unwrap(), "named-origin-submit");
    let db = scratch.path().join("bound.sqlite");
    let mut store = SqliteTaskStore::initialize(&db, NAMESPACE).unwrap();
    let deployment = store.deployment().clone();
    let reader = SqliteTaskStore::open_read_only(&db).unwrap();
    let raw = Connection::open(&db).unwrap();
    let count = |table: &str| {
        raw.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| {
            r.get::<_, i64>(0)
        })
        .unwrap()
    };
    assert!(
        !reader
            .verify_local_named_origin(&deployment, tuple)
            .unwrap()
    );
    let wrong = Deployment {
        incarnation: "wrong-incarnation".into(),
        ..deployment.clone()
    };
    assert!(matches!(
        store.submit_local_named_origin(&wrong, tuple),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let (p, c, d, i) = make(&blob_digest(b"caller-supplied revision"));
    assert!(matches!(
        store.submit_local_named_origin(&deployment, (&origin, source, &p, &c, &d, &i)),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    let altered = format!("{source}\n");
    assert!(matches!(
        store.submit_local_named_origin(
            &deployment,
            (&origin, &altered, &producer, &contract, &consumer, &input)
        ),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    let mut changed_slots = declaration.slots.clone();
    changed_slots.get_mut("right").unwrap().max_bytes -= 1;
    let changed =
        NamedReturnContract::new(contract.task().clone(), changed_slots.into_iter().collect())
            .unwrap();
    let mut changed_producer = producer.clone();
    changed_producer.output_contract = changed.digest();
    assert!(matches!(
        store.submit_local_named_origin(
            &deployment,
            (
                &origin,
                source,
                &changed_producer,
                &changed,
                &consumer,
                &input
            ),
        ),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    assert_eq!(count("invocation"), 0);

    // Both invocation inserts and the first pin update precede this fault.
    raw.execute_batch(
        "CREATE TRIGGER fail_dependent_pin BEFORE UPDATE OF executable_origin ON invocation
        WHEN NEW.task = 'down' BEGIN SELECT RAISE(ABORT, 'fixture'); END",
    )
    .unwrap();
    assert!(matches!(
        store.submit_local_named_origin(&deployment, tuple),
        Err(CommandError::Sqlite(_))
    ));
    assert_eq!(count("invocation"), 0);
    assert_eq!(count("attempt"), 0);
    assert_eq!(count("outcome_outbox"), 0);
    assert!(
        !reader
            .verify_local_named_origin(&deployment, tuple)
            .unwrap()
    );
    raw.execute_batch("DROP TRIGGER fail_dependent_pin")
        .unwrap();

    store.submit_local_named_origin(&deployment, tuple).unwrap();
    assert!(
        reader
            .verify_local_named_origin(&deployment, tuple)
            .unwrap()
    );
    let worker = store.register_worker("fixture").unwrap();
    store.submit_local_named_origin(&deployment, tuple).unwrap();
    assert_eq!(count("invocation"), 2);
    assert!(
        store
            .submit_local_named_dependency(&producer, &contract, &consumer, &input)
            .is_err()
    );
    assert!(
        reader
            .verify_local_named_dependency(&producer, &contract, &consumer, &input)
            .is_err()
    );
    assert!(store.ready(None, 10).unwrap().ready.is_empty());
    assert!(
        store
            .local_named_ready(&revision, 10)
            .unwrap()
            .ready
            .is_empty()
    );
    for id in [&producer.id, &consumer.id] {
        assert!(store.claim(id, &worker, 1_000).unwrap().is_none());
    }
    assert!(
        store
            .claim_local_named_plan(&producer, &contract, &worker, 1_000)
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .claim_local_named_consumer(&consumer, &input, &worker, 1_000)
            .unwrap()
            .is_none()
    );
    assert_eq!(count("attempt"), 0);

    raw.execute(
        "UPDATE invocation SET executable_origin = x'00' WHERE task = 'up'",
        [],
    )
    .unwrap();
    assert!(
        reader
            .verify_local_named_origin(&deployment, tuple)
            .is_err()
    );
    assert!(store.submit_local_named_origin(&deployment, tuple).is_err());
    raw.execute(
        "UPDATE invocation SET executable_origin = NULL, origin_required = 0 WHERE task = 'up'",
        [],
    )
    .unwrap();
    // Missing even both fields on one row cannot downgrade that row while
    // the peer still retains the named origin.
    assert!(
        store
            .claim_local_named_plan(&producer, &contract, &worker, 1_000)
            .unwrap()
            .is_none()
    );
    assert!(store.submit_local_named_origin(&deployment, tuple).is_err());
    assert_eq!(count("attempt"), 0);
    raw.execute("DELETE FROM invocation WHERE task = 'up'", [])
        .unwrap();
    assert!(
        reader
            .verify_local_named_origin(&deployment, tuple)
            .is_err()
    );
    assert!(store.submit_local_named_origin(&deployment, tuple).is_err());
    assert_eq!(count("invocation"), 1);

    // The previously supported unbound graph remains a separate route; it
    // cannot be retrofitted despite an equal complete declaration.
    let mut unbound =
        SqliteTaskStore::initialize(&scratch.path().join("unbound.sqlite"), NAMESPACE).unwrap();
    let deployment = unbound.deployment().clone();
    unbound
        .submit_local_named_dependency(&producer, &contract, &consumer, &input)
        .unwrap();
    assert!(
        unbound
            .submit_local_named_origin(&deployment, tuple)
            .is_err()
    );
    unbound
        .verify_local_named_dependency(&producer, &contract, &consumer, &input)
        .unwrap();
    let worker = unbound.register_worker("fixture").unwrap();
    assert!(
        unbound
            .claim_local_named_plan(&producer, &contract, &worker, 1_000)
            .unwrap()
            .is_some()
    );
}
