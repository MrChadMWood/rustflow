use super::*;
use crate::native_task::bundle;
use crate::test_scratch::Scratch;
use std::{fs, io::Write, os::unix::fs::DirBuilderExt, time::Duration};

fn fixture_origin(source: &[u8], slot: &str) -> SdkNamedOrigin {
    let left = json!({"id": "json", "version": 1, "max_bytes": 64});
    let right = json!({"id": "json", "version": 1, "max_bytes": 128});
    let evidence = json!({
        "loader": {"source_digest": blob_digest(source), "source_bytes": source.len()},
        "producer": {"slots": {"left": left, "right": right}},
        "consumer": {"codec": right},
        "edge": {"producer": "producer", "slot": slot, "consumer": "consumer", "parameter": "payload"},
    });
    let pin = identity::canonical(&json!([FORMAT, evidence]), PIN_LIMITS).unwrap();
    SdkNamedOrigin::from_evidence(pin, &evidence, PIN_LIMITS).unwrap()
}

#[test]
fn sdk_named_status_correlates_original_pair_offline_without_progress() {
    let scratch = Scratch::new("sdk-named-status");
    let database = scratch.path().join("native.db");
    let capture = scratch.path().join("capture.py");
    let source = b"# synthetic native acceptance fixture, no body runs";
    fs::write(&capture, source).unwrap();
    let cas_root = scratch.path().join("cas");
    let offline = scratch.path().join("cas-offline");
    let mut native = SqliteTaskStore::initialize(&database, NAMESPACE).unwrap();
    let deployment = native.deployment().clone();
    let origin = fixture_origin(source, "right");
    let producer = origin.producer.id.clone();
    let consumer = origin.consumer.id.clone();
    native
        .submit_sdk_named_origin(&deployment, &origin)
        .unwrap();
    fs::remove_file(&capture).unwrap();

    // A fresh process needs these exact IDs and deployment, not an origin,
    // commit key, or prepared result from either exchange.
    let read = || {
        assert!(!capture.exists() && !cas_root.exists());
        let reader = SqliteTaskStore::open_read_only(&database).unwrap();
        reader
            .read_sdk_named_status(&deployment, &producer, &consumer)
            .unwrap()
    };
    let pending = read();
    assert!(pending.producer.is_none() && pending.consumer.is_none());

    let worker = native.register_worker("named-status").unwrap();
    let attempt = native
        .claim_sdk_named_producer(&deployment, &origin, &worker, 15_000)
        .unwrap()
        .unwrap();
    let claimed = read();
    assert!(claimed.producer.is_none() && claimed.consumer.is_none());
    let bound = native.bind_sdk_named_producer(attempt, &origin).unwrap();
    let (stages, writers) = bound.lend(&native).unwrap();
    for (fd, value) in writers.into_iter().zip([b"false".as_slice(), b"20"]) {
        File::from(fd).write_all(value).unwrap();
    }
    let deadline = || Instant::now() + Duration::from_secs(10);
    fs::DirBuilder::new().mode(0o700).create(&cas_root).unwrap();
    let cas = LocalArtifacts::initialize(&cas_root, NAMESPACE).unwrap();
    let prepared = stages
        .install(
            &native,
            &BTreeMap::from([("left".into(), 5), ("right".into(), 2)]),
            &cas,
            deadline(),
        )
        .unwrap();
    let receipt = native
        .complete_sdk_named_producer(&prepared, &cas, deadline())
        .unwrap();
    let expected_bundle = prepared.bundle.clone();
    drop(prepared);
    drop(cas);
    fs::rename(&cas_root, &offline).unwrap();

    let partial = read();
    assert_eq!(
        partial.producer,
        Some((receipt.clone(), expected_bundle.clone()))
    );
    assert!(partial.consumer.is_none());
    assert_eq!(partial.input.producer(), &producer);
    assert_eq!(
        (partial.input.slot(), partial.input.parameter()),
        ("right", "payload")
    );
    assert_eq!(partial.consumer_codec, origin.consumer_codec);
    let epochs: (i64, i64) = native
        .conn
        .query_row(
            "SELECT epoch, (SELECT count(*) FROM attempt) FROM invocation WHERE task = 'consumer'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(epochs, (0, 1));

    // The original live fixture, not the passive read, claims the consumer.
    let attempt = native
        .claim_sdk_named_consumer(&deployment, &origin, &receipt, &worker, 15_000)
        .unwrap()
        .unwrap();
    let (input_receipt, codec, reference) = attempt.argument();
    assert_eq!(input_receipt, &receipt);
    assert_eq!(codec, &origin.contract.slots()["right"]);
    assert_eq!(reference, &expected_bundle.proposal().slots()["right"]);
    assert!(read().consumer.is_none());
    fs::rename(&offline, &cas_root).unwrap();
    let cas = LocalArtifacts::open(&cas_root, NAMESPACE).unwrap();
    let (stages, mut writer) = attempt.lend(&native, &origin).unwrap();
    writer.write_all(b"42").unwrap();
    drop(writer);
    let result = stages.install(&native, 2, &cas, deadline()).unwrap();
    let consumed = native
        .complete_sdk_named_consumer(&result, &cas, deadline())
        .unwrap();
    let managed = native
        .lookup_bundle(&consumed.completion.commit)
        .unwrap()
        .unwrap();
    assert_eq!(
        bundle::artifact_return(&managed).unwrap().blob_digest(),
        blob_digest(b"42")
    );
    drop(result);
    let alternate = fixture_origin(source, "left");
    // Keep only the original invocation identities on the read side.
    drop(origin);
    drop(cas);
    fs::rename(&cas_root, &offline).unwrap();
    drop(native);

    for _ in 0..2 {
        let accepted = read();
        assert_eq!(
            accepted.producer,
            Some((receipt.clone(), expected_bundle.clone()))
        );
        assert_eq!(accepted.consumer, Some((consumed.clone(), managed.clone())));
        assert_eq!(
            (accepted.input.slot(), accepted.input.parameter()),
            ("right", "payload")
        );
    }
    let reader = SqliteTaskStore::open_read_only(&database).unwrap();
    let mut other = deployment.clone();
    other.incarnation.push_str("-other");
    assert!(
        reader
            .read_sdk_named_status(&other, &producer, &consumer)
            .is_err()
    );
    assert!(
        reader
            .read_sdk_named_status(&deployment, &consumer, &producer)
            .is_err()
    );
    assert!(
        reader
            .read_sdk_named_status(&deployment, &alternate.producer.id, &alternate.consumer.id)
            .is_err()
    );
    let mut wrong_consumer = consumer.clone();
    wrong_consumer.task = "unrelated".into();
    assert!(
        reader
            .read_sdk_named_status(&deployment, &producer, &wrong_consumer)
            .is_err()
    );
    let raw = Connection::open(&database).unwrap();
    let counts: (i64, i64, i64) = raw
        .query_row(
            "SELECT (SELECT count(*) FROM attempt), (SELECT count(*) FROM accepted),
                (SELECT count(*) FROM outcome_outbox)",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(counts, (2, 2, 2));

    // Faults in durable metadata, not caller-supplied lookalike receipts.
    let rejects = || {
        assert!(
            reader
                .read_sdk_named_status(&deployment, &producer, &consumer)
                .is_err()
        )
    };
    raw.execute(
        "UPDATE accepted SET digest = ?1 WHERE task = 'producer'",
        [blob_digest(b"wrong")],
    )
    .unwrap();
    rejects();
    raw.execute(
        "UPDATE accepted SET digest = ?1 WHERE task = 'producer'",
        [&receipt.completion.outcome],
    )
    .unwrap();
    raw.execute(
        "UPDATE attempt SET id = 'other-attempt' WHERE task = 'consumer'",
        [],
    )
    .unwrap();
    rejects();
    raw.execute(
        "UPDATE attempt SET id = ?1 WHERE task = 'consumer'",
        [&consumed.completion.fence.attempt],
    )
    .unwrap();
    // Restoring the attempt ID removes the fault; deleting either link is
    // independently sufficient to refuse the accepted consumer.
    assert_eq!(read().consumer.unwrap().0, consumed);
    for table in ["attempt", "accepted"] {
        let original: Vec<u8> = raw
            .query_row(
                &format!("SELECT named_input FROM {table} WHERE task = 'consumer'"),
                [],
                |row| row.get(0),
            )
            .unwrap();
        raw.execute(
            &format!("UPDATE {table} SET named_input = NULL WHERE task = 'consumer'"),
            [],
        )
        .unwrap();
        rejects();
        raw.execute(
            &format!("UPDATE {table} SET named_input = ?1 WHERE task = 'consumer'"),
            [original],
        )
        .unwrap();
    }
    raw.execute("UPDATE invocation SET origin_required = 0, executable_origin = NULL WHERE task = 'consumer'", []).unwrap();
    rejects();
}
