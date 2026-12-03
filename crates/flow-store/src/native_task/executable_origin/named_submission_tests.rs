use super::*;
use crate::test_scratch::Scratch;

#[test]
#[ignore = "requires RF_NAMED_ORIGIN_FIXTURE from the real workspace fixture exporter"]
fn named_origin_submission_and_first_claim_are_exact_and_atomic() {
    let root = std::path::PathBuf::from(std::env::var_os("RF_NAMED_ORIGIN_FIXTURE").unwrap());
    let profile = flow_model::profile::parse(
        include_bytes!("../../../../../profiles/candidates/builder-linux-dx008.json"),
        true,
    )
    .unwrap();
    let fixture: serde_json::Value =
        serde_json::from_slice(&std::fs::read(root.join("port-origin-test.json")).unwrap())
            .unwrap();
    let reader = crate::Snapshot::open(&root, &profile).unwrap();
    let origin = reader
        .read_admitted_port_origin(
            fixture["command"].as_str().unwrap(),
            fixture["binding"].as_str().unwrap(),
        )
        .unwrap();
    let owner = origin.port().owner();
    let down = TaskOwner::new(owner.definition_id(), "down", NAMED_LIMITS).unwrap();
    use flow_model::workflow::partitions::ports::TaskPort;
    let selection = reader
        .read_constructed_named_consumer(
            fixture["construction"].as_str().unwrap(),
            origin.registry_sequence(),
            &TaskPort::named_output(owner, "right", NAMED_LIMITS).unwrap(),
            &TaskPort::input(&down, "payload", NAMED_LIMITS).unwrap(),
        )
        .unwrap();
    let source = fixture["source"].as_str().unwrap();
    let edge = NamedEdge {
        producer: "up",
        consumer: "down",
        parameter: "payload",
        slot: "right",
    };
    let (revision, declaration, _) = named_identity(&origin, source, &selection, &edge).unwrap();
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
    let tuple = (
        &origin, source, &producer, &contract, &consumer, &input, &selection,
    );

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
        store.submit_local_named_origin(&deployment, (&origin, source, &p, &c, &d, &i, &selection)),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    let altered = format!("{source}\n");
    assert!(matches!(
        store.submit_local_named_origin(
            &deployment,
            (
                &origin, &altered, &producer, &contract, &consumer, &input, &selection
            )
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
                &input,
                &selection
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

    let canonical = named_pin(tuple).unwrap();
    let mut old_pin: serde_json::Value = serde_json::from_slice(&canonical).unwrap();
    let fields = old_pin.as_array_mut().unwrap();
    assert_eq!(fields[0], "rustflow/native-named-executable-origin/v2");
    assert_eq!(fields[2], serde_json::to_value(&selection).unwrap());
    for id in [&producer.id, &consumer.id] {
        let retained: Vec<u8> = raw
            .query_row(
                "SELECT executable_origin FROM invocation WHERE (run,revision,task) = (?1,?2,?3)",
                params![id.run, id.revision, id.task],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(retained, canonical);
    }
    // Even if attached to the current rows, the older encoding carries no
    // independent consumer identity and cannot authorize a producer claim.
    fields[0] = "rustflow/native-named-executable-origin/v1".into();
    fields.remove(2);
    raw.execute(
        "UPDATE invocation SET executable_origin = ?1",
        [serde_json::to_vec(&old_pin).unwrap()],
    )
    .unwrap();
    assert!(
        reader
            .verify_local_named_origin(&deployment, tuple)
            .is_err()
    );
    assert!(matches!(
        store.claim_local_named_origin(&deployment, tuple, &worker, 1_000),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(count("attempt"), 0);
    raw.execute("UPDATE invocation SET executable_origin = ?1", [&canonical])
        .unwrap();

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
    assert!(matches!(
        unbound.claim_local_named_origin(&deployment, tuple, &worker, 1_000),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(
        unbound
            .claim_local_named_plan(&producer, &contract, &worker, 1_000)
            .unwrap()
            .is_some()
    );

    probe_named_origin_producer_claim(scratch.path(), tuple);
    probe_named_origin_acceptance(scratch.path(), tuple);
}

fn probe_named_origin_acceptance(root: &std::path::Path, tuple: NamedOriginSubmission<'_>) {
    use crate::native_artifacts::LocalArtifacts;
    use flow_model::artifact_ref::ArtifactRef;
    use std::{
        io::Write,
        os::unix::fs::DirBuilderExt,
        time::{Duration, Instant},
    };
    let reply = br#"{"version":1,"status":"object","size":{"left":5,"right":2}}"#;
    for label in [
        "wrong-length",
        "missing",
        "duplicate",
        "stale",
        "changed-pin",
        "rollback",
        "replay",
        "consumer-stale",
        "consumer-link",
        "consumer-producer-receipt",
        "consumer-malformed",
        "consumer-rollback",
        "consumer-replay",
    ] {
        let db = root.join(format!("accept-{label}.sqlite"));
        let mut store = SqliteTaskStore::initialize(&db, NAMESPACE).unwrap();
        let authority = store.deployment().clone();
        store.submit_local_named_origin(&authority, tuple).unwrap();
        let worker = store.register_worker("fixture").unwrap();
        let mut attempt = store
            .claim_local_named_origin(&authority, tuple, &worker, 30_000)
            .unwrap()
            .unwrap();
        let writers = store
            .lend_local_named_origin_stages(&mut attempt)
            .unwrap()
            .writers;
        for (fd, value) in writers.into_iter().zip([b"false".as_slice(), b"20"]) {
            std::fs::File::from(fd).write_all(value).unwrap();
        }
        let raw = Connection::open(&db).unwrap();
        let cas_root = root.join(format!("cas-{label}"));
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&cas_root)
            .unwrap();
        let cas = LocalArtifacts::initialize(&cas_root, NAMESPACE).unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        let commit = format!("local:{}", attempt.admission().fence.attempt);
        let left = ArtifactRef::local(NAMESPACE, &blob_digest(b"false"), 5).unwrap();
        match label {
            "wrong-length" | "missing" | "duplicate" => {
                let wrong = match label {
                    // "2" is valid JSON, but it's not the worker's complete prefix.
                    "wrong-length" => {
                        br#"{"version":1,"status":"object","size":{"left":5,"right":1}}"#.as_slice()
                    }
                    "missing" => br#"{"version":1,"status":"object","size":{"left":5}}"#,
                    _ => {
                        br#"{"version":1,"status":"object","size":{"left":5,"right":2,"right":2}}"#
                    }
                };
                assert!(
                    store
                        .complete_local_named_origin_staged(&mut attempt, wrong, &cas, deadline)
                        .is_err()
                );
                assert!(
                    cas.read_verified(&left, 5, deadline).is_err(),
                    "validate all slots before install"
                );
            }
            "stale" | "changed-pin" => {
                // Install and verify the original extents, then fault the DB
                // before the writer; durable bytes alone must not authorize it.
                store
                    .install_local_named_origin_reply(&mut attempt, reply, &cas, deadline)
                    .unwrap();
                if label == "stale" {
                    raw.execute("UPDATE attempt SET deadline = 0", []).unwrap();
                } else {
                    raw.execute(
                        "UPDATE invocation SET executable_origin = x'00' WHERE task = 'down'",
                        [],
                    )
                    .unwrap();
                }
                let expected = if label == "stale" {
                    Rejection::Stale
                } else {
                    Rejection::Conflict
                };
                assert!(
                    matches!(store.complete_installed_local_named_origin(&attempt, &cas, deadline),
                    Err(CommandError::Rejected(reason)) if reason == expected)
                );
                assert_eq!(cas.read_verified(&left, 5, deadline).unwrap(), b"false");
            }
            "rollback" => {
                raw.execute_batch(
                    "CREATE TRIGGER fail_accept BEFORE UPDATE OF state ON invocation
                    WHEN NEW.state = 'accepted' BEGIN SELECT RAISE(ABORT, 'fixture'); END",
                )
                .unwrap();
                assert!(matches!(
                    store.complete_local_named_origin_staged(&mut attempt, reply, &cas, deadline),
                    Err(CommandError::Sqlite(_))
                ));
                assert_eq!(cas.read_verified(&left, 5, deadline).unwrap(), b"false");
                raw.execute_batch("DROP TRIGGER fail_accept").unwrap();
            }
            "replay"
            | "consumer-stale"
            | "consumer-link"
            | "consumer-producer-receipt"
            | "consumer-malformed"
            | "consumer-rollback"
            | "consumer-replay" => {
                let not_accepted = Receipt {
                    completion: Completion {
                        fence: attempt.admission().fence.clone(),
                        commit: commit.clone(),
                        status: OutcomeStatus::Succeeded,
                        outcome: blob_digest(b"not accepted"),
                    },
                };
                assert!(
                    store
                        .claim_local_named_origin_consumer(
                            &authority,
                            tuple,
                            &not_accepted,
                            &worker,
                            1_000,
                        )
                        .unwrap()
                        .is_none()
                );
                let receipt = store
                    .complete_local_named_origin_staged(&mut attempt, reply, &cas, deadline)
                    .unwrap();
                let (_, bundle) = store.lookup_named_bundle(&commit).unwrap().unwrap();
                let storage =
                    crate::artifact_verification::named_returns::NamedReturnStorage::default();
                assert!(
                    store
                        .complete_named_bundle(&receipt.completion, &bundle, &storage, 0, deadline)
                        .is_err()
                );
                assert!(
                    store
                        .complete_local_named_origin_staged(&mut attempt, reply, &cas, deadline)
                        .is_err()
                );
                if label != "replay" {
                    probe_origin_consumer_completion(
                        &mut store, &raw, tuple, &receipt, &worker, label,
                    );
                    continue;
                }
                probe_origin_consumer(
                    &mut store, &raw, &cas, &cas_root, tuple, &receipt, &bundle, &worker,
                );
                assert_eq!(store.replay_local_named_origin(&attempt).unwrap(), receipt);
                raw.execute(
                    "UPDATE invocation SET executable_origin = x'00' WHERE task = 'down'",
                    [],
                )
                .unwrap();
                assert!(store.replay_local_named_origin(&attempt).is_err());
                assert_eq!(
                    raw.query_row("SELECT count(*) FROM outcome_outbox", [], |row| row
                        .get::<_, i64>(0))
                        .unwrap(),
                    1
                );
                assert_eq!(
                    store.lookup_named_bundle(&commit).unwrap(),
                    Some((receipt, bundle))
                );
                continue;
            }
            _ => unreachable!(),
        }
        assert!(store.replay_local_named_origin(&attempt).is_err());
        assert!(
            store
                .complete_local_named_origin_staged(&mut attempt, reply, &cas, deadline)
                .is_err()
        );
        assert!(store.lend_local_named_origin_stages(&mut attempt).is_err());
        assert!(store.lookup_named_bundle(&commit).unwrap().is_none());
        assert_eq!(
            raw.query_row(
                "SELECT (SELECT count(*) FROM outcome_outbox), (SELECT state FROM attempt),
                    (SELECT state FROM invocation WHERE task='up'),
                    (SELECT state FROM invocation WHERE task='down')",
                [],
                |row| Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?
                )),
            )
            .unwrap(),
            (0, "dispatch".into(), "claimed".into(), "ready".into())
        );
    }
}

fn probe_origin_consumer_completion(
    store: &mut SqliteTaskStore,
    raw: &Connection,
    tuple: NamedOriginSubmission<'_>,
    producer_receipt: &Receipt,
    worker: &str,
    label: &str,
) {
    use flow_model::result_bundle::{ProposedOutcome, ResultBundle, ReturnValue};

    let deployment = store.deployment().clone();
    let mut attempt = store
        .claim_local_named_origin_consumer(&deployment, tuple, producer_receipt, worker, 30_000)
        .unwrap()
        .unwrap();
    let scalar = |n| {
        ResultBundle::new(
            NAMESPACE,
            ProposedOutcome::Succeeded {
                returned: Some(ReturnValue::Integer(n)),
                outputs: vec![],
                checks: vec![],
            },
        )
        .unwrap()
    };
    let bundle = scalar(42);
    let fence = attempt.admission().fence.clone();
    let commit = format!("local:{}", fence.attempt);
    let completion = Completion {
        fence,
        commit: commit.clone(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    assert!(store.complete(&completion).is_err());
    assert!(store.complete_bundle(&completion, &bundle).is_err());
    assert!(
        store
            .complete_local_named_origin_consumer(&mut attempt, bundle.clone())
            .is_err()
    );
    store
        .begin_local_named_origin_consumer_exchange(&mut attempt)
        .unwrap();
    assert!(
        store
            .begin_local_named_origin_consumer_exchange(&mut attempt)
            .is_err()
    );

    let changed_link = |table: &str| {
        let sql = format!("SELECT named_input FROM {table} WHERE task = 'down'");
        let retained: Vec<u8> = raw.query_row(&sql, [], |row| row.get(0)).unwrap();
        let mut wrong: serde_json::Value = serde_json::from_slice(&retained).unwrap();
        wrong["port"]["name"] = "left".into();
        raw.execute(
            &format!("UPDATE {table} SET named_input = ?1 WHERE task = 'down'"),
            [serde_json::to_vec(&wrong).unwrap()],
        )
        .unwrap();
        (retained, wrong)
    };
    let mut expected = Rejection::Conflict;
    let mut proposed = bundle.clone();
    match label {
        "consumer-stale" => {
            raw.execute("UPDATE attempt SET deadline = 0 WHERE task = 'down'", [])
                .unwrap();
            expected = Rejection::Stale;
        }
        "consumer-link" => {
            changed_link("attempt");
        }
        "consumer-producer-receipt" => {
            // The original bundle and its outcome still agree. Change only
            // a retained field of the receipt after the consumer observed it.
            let other = store.register_worker("different-worker").unwrap();
            raw.execute("UPDATE attempt SET worker = ?1 WHERE task = 'up'", [other])
                .unwrap();
        }
        "consumer-malformed" => {
            proposed = ResultBundle::new(NAMESPACE, ProposedOutcome::Failed).unwrap();
            expected = Rejection::Invalid;
        }
        "consumer-rollback" => raw
            .execute_batch(
                "CREATE TRIGGER fail_consumer_accept BEFORE UPDATE OF state ON invocation
             WHEN NEW.task = 'down' AND NEW.state = 'accepted'
             BEGIN SELECT RAISE(ABORT,'fixture'); END",
            )
            .unwrap(),
        "consumer-replay" => (),
        _ => unreachable!(),
    }
    let result = store.complete_local_named_origin_consumer(&mut attempt, proposed);
    if label == "consumer-replay" {
        let receipt = result.unwrap();
        assert_eq!(receipt.completion, completion);
        assert_eq!(store.lookup_bundle(&commit).unwrap(), Some(bundle.clone()));
        raw.execute("UPDATE attempt SET deadline = 0 WHERE task = 'down'", [])
            .unwrap();
        assert_eq!(
            store.replay_local_named_origin_consumer(&attempt).unwrap(),
            receipt
        );
        assert!(store.complete_bundle(&completion, &bundle).is_err());
        assert!(
            store
                .complete_local_named_origin_consumer(&mut attempt, scalar(43))
                .is_err()
        );
        let (link, wrong) = changed_link("accepted");
        assert_eq!(wrong["parameter"], "payload");
        assert_eq!(wrong["producer"], serde_json::json!(producer_receipt));
        assert_eq!(wrong["consumer"], serde_json::json!(completion));
        assert!(store.replay_local_named_origin_consumer(&attempt).is_err());
        raw.execute(
            "UPDATE accepted SET named_input = ?1 WHERE task = 'down'",
            [&link],
        )
        .unwrap();
        raw.execute(
            "UPDATE accepted SET bundle = ?1 WHERE task = 'down'",
            [scalar(43).canonical_bytes()],
        )
        .unwrap();
        assert!(store.replay_local_named_origin_consumer(&attempt).is_err());
        raw.execute(
            "UPDATE accepted SET bundle = ?1 WHERE task = 'down'",
            [bundle.canonical_bytes()],
        )
        .unwrap();
        assert_eq!(
            store.replay_local_named_origin_consumer(&attempt).unwrap(),
            receipt
        );
    } else {
        if label == "consumer-rollback" {
            assert!(matches!(result, Err(CommandError::Sqlite(_))));
            raw.execute_batch("DROP TRIGGER fail_consumer_accept")
                .unwrap();
        } else {
            assert!(
                matches!(result, Err(CommandError::Rejected(reason)) if reason == expected),
                "{label}: {result:?}"
            );
        }
        assert!(store.replay_local_named_origin_consumer(&attempt).is_err());
        assert!(
            store
                .complete_local_named_origin_consumer(&mut attempt, bundle)
                .is_err()
        );
        assert!(store.lookup(&commit).unwrap().is_none());
        assert!(store.lookup_bundle(&commit).unwrap().is_none());
    }
    if label == "consumer-producer-receipt" {
        raw.execute("UPDATE attempt SET worker = ?1 WHERE task = 'up'", [worker])
            .unwrap();
    }
    assert_eq!(
        store
            .lookup(&producer_receipt.completion.commit)
            .unwrap()
            .as_ref(),
        Some(producer_receipt)
    );
    let accepted = label == "consumer-replay";
    assert_eq!(
        raw.query_row(
            "SELECT (SELECT count(*) FROM accepted), (SELECT count(*) FROM outcome_outbox),
                    (SELECT state FROM attempt WHERE task = 'down'),
                    (SELECT state FROM invocation WHERE task = 'down')",
            [],
            |row| Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?
            )),
        )
        .unwrap(),
        if accepted {
            (2, 2, "accepted".into(), "accepted".into())
        } else {
            (1, 1, "dispatch".into(), "claimed".into())
        },
        "{label}"
    );
    assert!(
        store
            .begin_local_named_origin_consumer_exchange(&mut attempt)
            .is_err()
    );
    assert!(
        store
            .claim_local_named_origin_consumer(&deployment, tuple, producer_receipt, worker, 30_000)
            .unwrap()
            .is_none()
    );
}

#[allow(clippy::too_many_arguments)]
fn probe_origin_consumer(
    store: &mut SqliteTaskStore,
    raw: &Connection,
    cas: &crate::native_artifacts::LocalArtifacts,
    cas_root: &std::path::Path,
    tuple: NamedOriginSubmission<'_>,
    receipt: &Receipt,
    bundle: &flow_model::result_bundle::NamedReturnBundle,
    worker: &str,
) {
    use std::time::{Duration, Instant};
    let (origin, source, producer, contract, consumer, input, selection) = tuple;
    let authority = store.deployment().clone();
    let claim = |store: &mut SqliteTaskStore, expected: &Receipt| {
        store.claim_local_named_origin_consumer(&authority, tuple, expected, worker, 30_000)
    };
    assert!(store.claim(&consumer.id, worker, 1_000).unwrap().is_none());
    assert!(
        store
            .claim_local_named_consumer(consumer, input, worker, 1_000)
            .unwrap()
            .is_none()
    );
    let mut wrong = receipt.clone();
    wrong.completion.fence.attempt = "other-producer-attempt".into();
    wrong.completion.commit = "local:other-producer-attempt".into();
    assert!(matches!(
        claim(store, &wrong),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let sibling = LocalNamedInput::new("payload", &producer.id, contract, "left").unwrap();
    let mut wrong_consumer = consumer.clone();
    wrong_consumer.inputs = sibling.digest();
    assert!(matches!(
        store.claim_local_named_origin_consumer(
            &authority,
            (
                origin,
                source,
                producer,
                contract,
                &wrong_consumer,
                &sibling,
                selection
            ),
            receipt,
            worker,
            30_000,
        ),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    let canonical = named_pin(tuple).unwrap();
    raw.execute(
        "UPDATE invocation SET executable_origin = x'00' WHERE task = 'down'",
        [],
    )
    .unwrap();
    assert!(matches!(
        claim(store, receipt),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    raw.execute(
        "UPDATE invocation SET executable_origin = ?1 WHERE task = 'down'",
        [&canonical],
    )
    .unwrap();

    // A conflicting complete canonical bundle with the same attempt and
    // commit is still not the exact accepted outcome supplied by the runner.
    let left = bundle.proposal().slots()["left"].clone();
    let swapped = flow_model::result_bundle::NamedReturnBundle::new_named(
        NAMESPACE,
        contract,
        vec![("left".into(), left.clone()), ("right".into(), left)],
    )
    .unwrap();
    raw.execute(
        "UPDATE accepted SET bundle = ?1, digest = ?2",
        params![swapped.canonical_bytes(), swapped.outcome_digest()],
    )
    .unwrap();
    assert!(matches!(
        claim(store, receipt),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    raw.execute(
        "UPDATE accepted SET bundle = ?1, digest = ?2",
        params![bundle.canonical_bytes(), bundle.outcome_digest()],
    )
    .unwrap();

    raw.execute_batch(
        "CREATE TRIGGER fail_link BEFORE UPDATE OF named_input ON attempt
        BEGIN SELECT RAISE(ABORT,'fixture'); END",
    )
    .unwrap();
    assert!(matches!(
        claim(store, receipt),
        Err(CommandError::Sqlite(_))
    ));
    assert_eq!(
        raw.query_row("SELECT count(*) FROM attempt", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        1
    );
    raw.execute_batch("DROP TRIGGER fail_link").unwrap();
    let attempt = claim(store, receipt).unwrap().unwrap();
    let (parameter, slot, accepted, codec, reference) = attempt.argument();
    assert_eq!((parameter, slot, accepted), ("payload", "right", receipt));
    assert_eq!(codec, &contract.slots()["right"]);
    assert_eq!(reference, &bundle.proposal().slots()["right"]);
    let link: Vec<u8> = raw
        .query_row(
            "SELECT named_input FROM attempt WHERE task = 'down'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let wire: serde_json::Value = serde_json::from_slice(&link).unwrap();
    assert_eq!(
        wire["consumer"],
        serde_json::json!(attempt.admission().fence)
    );
    assert_eq!(wire["producer"], serde_json::json!(receipt));
    assert_eq!(wire["reference"], reference.to_value());
    assert_eq!(wire["parameter"], "payload");
    assert_eq!(wire["port"]["name"], "right");
    let deadline = Instant::now() + Duration::from_secs(10);
    assert_eq!(
        store
            .read_local_named_origin_argument(&attempt, cas, deadline)
            .unwrap(),
        b"20"
    );
    raw.execute(
        "UPDATE attempt SET named_input = x'00' WHERE task = 'down'",
        [],
    )
    .unwrap();
    assert!(matches!(
        store.read_local_named_origin_argument(&attempt, cas, deadline),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    raw.execute(
        "UPDATE attempt SET named_input = ?1 WHERE task = 'down'",
        [&link],
    )
    .unwrap();
    std::fs::remove_dir_all(cas_root).unwrap();
    assert!(matches!(
        store.read_local_named_origin_argument(&attempt, cas, deadline),
        Err(CommandError::Artifact(_))
    ));
    assert!(claim(store, receipt).unwrap().is_none());
    raw.execute("UPDATE attempt SET deadline = 0 WHERE task = 'down'", [])
        .unwrap();
    assert!(matches!(
        store.read_local_named_origin_argument(&attempt, cas, deadline),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    store.recover_expired(&consumer.id).unwrap();
    assert!(claim(store, receipt).unwrap().is_none());
    let completion = Completion {
        fence: attempt.admission().fence.clone(),
        commit: format!("local:{}", attempt.admission().fence.attempt),
        status: OutcomeStatus::Failed,
        outcome: local_preview::failed_outcome(),
    };
    assert!(store.complete(&completion).is_err());
    assert!(store.lookup(&completion.commit).unwrap().is_none());
}

fn probe_named_origin_producer_claim(root: &std::path::Path, tuple: NamedOriginSubmission<'_>) {
    let (origin, source, producer, contract, consumer, input, selection) = tuple;
    let db = root.join("claim.sqlite");
    let mut store = SqliteTaskStore::initialize(&db, NAMESPACE).unwrap();
    let deployment = store.deployment().clone();
    store.submit_local_named_origin(&deployment, tuple).unwrap();
    let worker = store.register_worker("fixture").unwrap();
    let competitor = store.register_worker("competitor").unwrap();
    let reader = SqliteTaskStore::open_read_only(&db).unwrap();
    let raw = Connection::open(&db).unwrap();
    let count_attempts = || {
        raw.query_row("SELECT count(*) FROM attempt", [], |r| r.get::<_, i64>(0))
            .unwrap()
    };
    let wrong = Deployment {
        incarnation: "wrong-deployment".into(),
        ..deployment.clone()
    };
    assert!(matches!(
        store.claim_local_named_origin(&wrong, tuple, &worker, 1_000),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        store.claim_local_named_origin(&deployment, tuple, "not-registered", 1_000),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    for bad in [0, MAX_LEASE_MS + 1] {
        assert!(matches!(
            store.claim_local_named_origin(&deployment, tuple, &worker, bad),
            Err(CommandError::Rejected(Rejection::Invalid))
        ));
    }
    let altered = format!("{source}\n");
    assert!(matches!(
        store.claim_local_named_origin(
            &deployment,
            (
                origin, &altered, producer, contract, consumer, input, selection
            ),
            &worker,
            1_000
        ),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    // A well-formed alternate input cannot borrow the originally pinned edge.
    let other_input = LocalNamedInput::new("payload", &producer.id, contract, "left").unwrap();
    let mut other_consumer = consumer.clone();
    other_consumer.inputs = other_input.digest();
    assert!(matches!(
        store.claim_local_named_origin(
            &deployment,
            (
                origin,
                source,
                producer,
                contract,
                &other_consumer,
                &other_input,
                selection
            ),
            &worker,
            1_000
        ),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    let canonical = named_pin(tuple).unwrap();
    for task in [&producer.id.task, &consumer.id.task] {
        raw.execute(
            "UPDATE invocation SET executable_origin = x'00' WHERE task = ?1",
            [task],
        )
        .unwrap();
        assert!(matches!(
            store.claim_local_named_origin(&deployment, tuple, &worker, 1_000),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        raw.execute(
            "UPDATE invocation SET origin_required = 0, executable_origin = NULL WHERE task = ?1",
            [task],
        )
        .unwrap();
        assert!(matches!(
            store.claim_local_named_origin(&deployment, tuple, &worker, 1_000),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        assert!(
            store
                .claim_local_named_plan(producer, contract, &worker, 1_000)
                .unwrap()
                .is_none()
        );
        raw.execute(
            "UPDATE invocation SET origin_required = 1, executable_origin = ?2 WHERE task = ?1",
            params![task, &canonical],
        )
        .unwrap();
    }
    raw.execute(
        "UPDATE invocation SET predecessors = '[]' WHERE task = 'down'",
        [],
    )
    .unwrap();
    assert!(matches!(
        store.claim_local_named_origin(&deployment, tuple, &worker, 1_000),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    raw.execute(
        "UPDATE invocation SET predecessors = '[\"up\"]' WHERE task = 'down'",
        [],
    )
    .unwrap();

    // The existing attempt writer inserts before updating the invocation.
    raw.execute_batch(
        "CREATE TRIGGER fail_claim BEFORE UPDATE OF state ON invocation
        WHEN NEW.state = 'claimed' BEGIN SELECT RAISE(ABORT, 'fixture'); END",
    )
    .unwrap();
    assert!(matches!(
        store.claim_local_named_origin(&deployment, tuple, &worker, 1_000),
        Err(CommandError::Sqlite(_))
    ));
    assert_eq!(count_attempts(), 0);
    assert!(
        reader
            .verify_local_named_origin(&deployment, tuple)
            .unwrap()
    );
    raw.execute_batch("DROP TRIGGER fail_claim").unwrap();

    let barrier = std::sync::Barrier::new(2);
    let mut peer = SqliteTaskStore::open(&db).unwrap();
    let (first, second) = std::thread::scope(|scope| {
        let launch = scope.spawn(|| {
            barrier.wait();
            peer.claim_local_named_origin(&deployment, tuple, &competitor, 30_000)
                .unwrap()
        });
        barrier.wait();
        (
            store
                .claim_local_named_origin(&deployment, tuple, &worker, 30_000)
                .unwrap(),
            launch.join().unwrap(),
        )
    });
    assert_ne!(first.is_some(), second.is_some());
    let mut attempt = first.or(second).unwrap();
    assert_eq!(count_attempts(), 1);
    assert_eq!(&attempt.admission().invocation, producer);
    assert!(attempt.admission().predecessors.is_empty());
    let fence = attempt.admission().fence.clone();
    assert_eq!(fence.epoch, 1);
    assert!(
        store
            .claim_local_named_origin(&deployment, tuple, &worker, 1_000)
            .unwrap()
            .is_none()
    );
    assert!(store.claim(&consumer.id, &worker, 1_000).unwrap().is_none());
    assert!(
        store
            .claim_local_named_consumer(consumer, input, &worker, 1_000)
            .unwrap()
            .is_none()
    );
    reader.verify_local_named_origin_attempt(&attempt).unwrap();
    let completion = Completion {
        fence: fence.clone(),
        commit: format!("local:{}", fence.attempt),
        status: OutcomeStatus::Failed,
        outcome: local_preview::failed_outcome(),
    };
    assert!(matches!(
        store.complete(&completion),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(reader.lookup(&completion.commit).unwrap().is_none());

    raw.execute(
        "UPDATE invocation SET executable_origin = x'00' WHERE task = 'down'",
        [],
    )
    .unwrap();
    assert!(matches!(
        reader.verify_local_named_origin_attempt(&attempt),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        reader.lend_local_named_origin_stages(&mut attempt),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    raw.execute(
        "UPDATE invocation SET executable_origin = ?1 WHERE task = 'down'",
        [&canonical],
    )
    .unwrap();
    raw.execute("UPDATE attempt SET id = 'different-attempt'", [])
        .unwrap();
    assert!(matches!(
        reader.verify_local_named_origin_attempt(&attempt),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    raw.execute("UPDATE attempt SET id = ?1, deadline = 0", [&fence.attempt])
        .unwrap();
    assert!(matches!(
        reader.verify_local_named_origin_attempt(&attempt),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(matches!(
        reader.lend_local_named_origin_stages(&mut attempt),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert_eq!(count_attempts(), 1);
}
