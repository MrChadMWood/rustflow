use super::*;
use crate::test_scratch::Scratch;
use flow_model::{native_consumption::ConsumptionScope, protected_admission::StableKey};
use serde_json::json;
use std::{num::NonZeroU64, sync::Barrier, thread};

fn scope(incarnation: &str) -> ConsumptionScope {
    ConsumptionScope::new("space", "consumer", "target", incarnation, NonZeroU64::MIN).unwrap()
}

fn writes() -> WriteSet {
    WriteSet::new(
        StableKey::new("space").unwrap(),
        &[
            WriteScope::Resource(StableKey::new("inbox").unwrap()),
            WriteScope::Asset {
                asset: StableKey::new("target").unwrap(),
                partition: None,
            },
        ],
    )
    .unwrap()
}

fn intent(operation: &str, selection: &str, items: &[u8]) -> ProtectedConsumptionIntent {
    serde_json::from_value(json!({
        "scope": scope("first"),
        "operation": operation,
        "selection": blob_digest(selection.as_bytes()),
        "inputs": items.iter().map(|item| format!("materialization:{}", blob_digest(&[*item]))).collect::<Vec<_>>()
    })).unwrap()
}

#[test]
fn lost_acknowledgement_recovers_exact_result_and_replay_makes_no_writes() {
    let scratch = Scratch::new("destination-inbox-reopen");
    let path = scratch.path().join("inbox.sqlite");
    let scope = scope("first").digest();
    let writes = writes();
    let intent = intent("load", "cut", &[1, 2]);
    let mut writer = Inbox::initialize(&path, &scope, &writes).unwrap();
    assert_eq!(writer.lookup(&intent).unwrap(), None);
    let mut reader = Inbox::open_reader(&path, &scope, &writes).unwrap();
    assert!(reader.conn.is_readonly("main").unwrap());
    assert_eq!(reader.apply(&intent, &writes), Err(InboxError::ReadOnly));
    let original = writer.apply(&intent, &writes).unwrap();
    assert_eq!(original.changed_rows(), 2);
    drop(writer); // Recover without using the writer or its acknowledgement.
    assert_eq!(reader.lookup(&intent).unwrap().as_ref(), Some(&original));
    assert_eq!(reader.effect_count().unwrap(), 2);
    let mut writer = Inbox::open_writer(&path, &scope, &writes).unwrap();
    assert_eq!(
        writer
            .conn
            .pragma_query_value(None, "synchronous", |row| row.get::<_, i32>(0))
            .unwrap(),
        2
    );
    assert_eq!(writer.conn.total_changes(), 0);
    assert_eq!(writer.apply(&intent, &writes).unwrap(), original);
    assert_eq!(writer.conn.total_changes(), 0);
    assert_eq!(reader.effect_count().unwrap(), 2);
}

#[test]
fn normalized_lookup_and_replay_require_both_exact_reader_pins() {
    let scratch = Scratch::new("destination-inbox-orders-pins");
    let scope = scope("first").digest();
    let writes = writes();
    let intent = intent("load", "original", &[1]);
    let original = orders::Batch {
        pins: orders::ReaderPins {
            source_schema: blob_digest(b"schema-v2"),
            reader: blob_digest(b"reader-v2"),
        },
        rows: vec![orders::Order {
            sequence: 1,
            order: "A-17".into(),
            units: 2,
            currency: Some("EUR".into()),
        }],
    };
    let substitutions = [
        orders::ReaderPins {
            source_schema: blob_digest(b"schema-v1"),
            ..original.pins.clone()
        },
        orders::ReaderPins {
            reader: blob_digest(b"reader-v1"),
            ..original.pins.clone()
        },
    ];
    for (index, pins) in substitutions.into_iter().enumerate() {
        let path = scratch.path().join(format!("crossed-{index}.sqlite"));
        let mut writer =
            Inbox::initialize_orders(&path, &scope, &writes, orders::Target::Audit).unwrap();
        let crossed = orders::Batch {
            pins,
            rows: original.rows.clone(),
        };
        let receipt = writer.apply_orders(&intent, &writes, &crossed).unwrap();
        let reader =
            Inbox::open_orders(&path, &scope, &writes, orders::Target::Audit, false).unwrap();
        // The destination's whole receipt and effect are self-consistent.
        assert_eq!(
            reader.lookup_orders(&intent, &crossed.pins),
            Ok(Some(receipt))
        );
        assert_eq!(
            reader.lookup_orders(&intent, &original.pins),
            Err(InboxError::BindingMismatch)
        );
        assert_eq!(
            writer.apply_orders(&intent, &writes, &original),
            Err(InboxError::BindingMismatch)
        );
        assert_eq!(reader.effect_count(), Ok(1));
    }
}

#[test]
fn merge_receipt_reopens_original_zero_after_business_row_changes() {
    let scratch = Scratch::new("destination-merge-noop");
    let path = scratch.path().join("merge.sqlite");
    let scope = scope("first").digest();
    let writes = writes();
    let mut writer =
        Inbox::initialize_orders(&path, &scope, &writes, orders::Target::Merge).unwrap();
    assert!(matches!(
        Inbox::open_orders(&path, &scope, &writes, orders::Target::Audit, false),
        Err(InboxError::Format)
    ));
    let batch = |sequence, units| orders::Batch {
        pins: orders::ReaderPins {
            source_schema: blob_digest(b"orders-v2"),
            reader: blob_digest(b"reader-v2"),
        },
        rows: vec![orders::Order {
            sequence,
            order: "A-17".into(),
            units,
            currency: None,
        }],
    };
    let first = intent("first", "cut-1", &[1]);
    let noop = intent("noop", "cut-2", &[2]);
    let changed = intent("changed", "cut-3", &[3]);
    let first_receipt = writer.apply_orders(&first, &writes, &batch(1, 2)).unwrap();
    assert_eq!(first_receipt.changed_rows(), 1);
    let equal = batch(2, 2);
    let receipt = writer.apply_orders(&noop, &writes, &equal).unwrap();
    assert_eq!(receipt.changed_rows(), 0);
    let changed_receipt = writer
        .apply_orders(&changed, &writes, &batch(3, 3))
        .unwrap();
    assert_eq!(changed_receipt.changed_rows(), 1);
    let reader = Inbox::open_orders(&path, &scope, &writes, orders::Target::Merge, false).unwrap();
    assert_eq!(
        reader.lookup_orders(&noop, &equal.pins).unwrap(),
        Some(receipt.clone())
    );
    let changes = writer.conn.total_changes();
    assert_eq!(
        writer.apply_orders(&noop, &writes, &equal).unwrap(),
        receipt
    );
    assert_eq!(writer.conn.total_changes(), changes);
    writer.conn.execute_batch("DROP TABLE orders").unwrap();
    let historical = |confirmation| {
        Inbox::read_orders_merge_observation(&path, &writes, &equal.pins, confirmation)
    };
    let inserted = historical(&first_receipt).unwrap();
    let original = historical(&receipt).unwrap();
    let successor = historical(&changed_receipt).unwrap();
    assert_eq!(inserted.branch, orders::merge::Branch::Insert);
    assert_eq!(inserted.prior_target_version, None);
    assert_eq!(original.branch, orders::merge::Branch::Retain);
    assert_eq!(original.prior_target_version, Some(inserted.target_version));
    assert_eq!(successor.branch, orders::merge::Branch::Update);
    assert_eq!(
        successor.prior_target_version.as_deref(),
        Some(original.target_version.as_str())
    );
    assert!(serde_json::to_value(&original.transform).unwrap()["write_derivations"].is_null());
    assert_eq!(inserted.transform, successor.transform);
    assert_eq!(original.source_schema, equal.pins.source_schema);
    assert_eq!(original.reader, equal.pins.reader);
    assert_eq!(original.target_schema, orders::merge::target_schema());
    assert_eq!(original.target_schema, successor.target_schema);
    assert_eq!(
        original.target_version,
        blob_digest(br#"{"order_id":"A-17","units":2,"currency":null}"#)
    );
    assert_ne!(original.target_version, successor.target_version);
    let crossed =
        ConsumptionConfirmation::for_intent(&noop, changed_receipt.receipt_digest(), 0).unwrap();
    assert_eq!(historical(&crossed), Err(InboxError::InconsistentTerminal));
    // Changing only the successor's prior row to another valid, distinct
    // body would still imply an update. The accepted receipt binds the actual
    // prior version, so this cannot supply a new provenance account.
    writer
        .conn
        .execute(
            "UPDATE inbox_order_merge SET before_body = ?1 WHERE operation = 'changed'",
            [br#"{"order_id":"A-17","units":4,"currency":null}"#.as_slice()],
        )
        .unwrap();
    assert_eq!(
        historical(&changed_receipt),
        Err(InboxError::InconsistentTerminal)
    );
    writer
        .conn
        .execute(
            "UPDATE inbox_order_merge SET changed_rows = 1 WHERE operation = 'noop'",
            [],
        )
        .unwrap();
    assert_eq!(historical(&receipt), Err(InboxError::InconsistentTerminal));
    assert_eq!(reader.effect_count(), Ok(3));
}

#[test]
fn merge_refuses_persistent_trigger_on_the_last_receipt_write() {
    let scratch = Scratch::new("destination-merge-late-trigger");
    let path = scratch.path().join("merge.sqlite");
    let scope = scope("first").digest();
    let writes = writes();
    let mut writer =
        Inbox::initialize_orders(&path, &scope, &writes, orders::Target::Merge).unwrap();
    let batch = |sequence| orders::Batch {
        pins: orders::ReaderPins {
            source_schema: blob_digest(b"orders-v2"),
            reader: blob_digest(b"reader-v2"),
        },
        rows: vec![orders::Order {
            sequence,
            order: "A-17".into(),
            units: 2,
            currency: None,
        }],
    };
    let first = intent("first", "cut-1", &[1]);
    let noop = intent("noop", "cut-2", &[2]);
    let original = writer.apply_orders(&first, &writes, &batch(1)).unwrap();
    let body = |conn: &Connection| -> Vec<u8> {
        conn.query_row("SELECT body FROM orders WHERE id = 1", [], |row| row.get(0))
            .unwrap()
    };
    let before = body(&writer.conn);
    // Install the trigger after the writer opened. The insert it intercepts
    // happens after business-row observation and construction of the receipt.
    Connection::open(&path)
        .unwrap()
        .execute_batch(
            "CREATE TABLE unrelated (value INTEGER);
             CREATE TRIGGER late_receipt_effect AFTER INSERT ON inbox_delivery BEGIN
                 UPDATE orders SET body = CAST('unobserved' AS BLOB) WHERE id = 1;
                 INSERT INTO unrelated VALUES (1);
             END;",
        )
        .unwrap();
    let next = batch(2);
    assert_eq!(
        writer.apply_orders(&noop, &writes, &next),
        Err(InboxError::BindingMismatch)
    );
    assert_eq!(body(&writer.conn), before);
    let unrelated: i64 = writer
        .conn
        .query_row("SELECT count(*) FROM unrelated", [], |row| row.get(0))
        .unwrap();
    assert_eq!(unrelated, 0);
    assert_eq!(writer.effect_count(), Ok(1));
    assert_eq!(writer.lookup_orders(&noop, &next.pins), Ok(None));
    assert_eq!(writer.lookup_orders(&first, &next.pins), Ok(Some(original)));
}

#[test]
fn format_and_complete_binding_are_required() {
    let scratch = Scratch::new("destination-inbox-binding");
    let path = scratch.path().join("inbox.sqlite");
    let unrelated = scratch.path().join("other.sqlite");
    let scope_digest = scope("first").digest();
    let writes = writes();
    assert!(Inbox::open_writer(&path, &scope_digest, &writes).is_err());
    assert!(Inbox::open_reader(&path, &scope_digest, &writes).is_err());
    assert!(!path.exists());
    Connection::open(&unrelated)
        .unwrap()
        .execute("CREATE TABLE other (x TEXT)", [])
        .unwrap();
    assert!(matches!(
        Inbox::open_writer(&unrelated, &scope_digest, &writes),
        Err(InboxError::Format)
    ));
    assert!(matches!(
        Inbox::initialize(&unrelated, &scope_digest, &writes),
        Err(InboxError::Io)
    ));
    let mut writer = Inbox::initialize(&path, &scope_digest, &writes).unwrap();
    assert!(matches!(
        Inbox::initialize(&path, &scope_digest, &writes),
        Err(InboxError::Io)
    ));
    let subset = WriteSet::new(writes.namespace().clone(), &writes.scopes()[..1]).unwrap();
    let other_incarnation = scope("second");
    assert!(matches!(
        Inbox::open_reader(&path, &other_incarnation.digest(), &writes),
        Err(InboxError::BindingMismatch)
    ));
    assert!(matches!(
        Inbox::open_writer(&path, &scope_digest, &subset),
        Err(InboxError::BindingMismatch)
    ));
    let original = intent("load", "cut", &[1]);
    assert_eq!(
        writer.apply(&original, &subset),
        Err(InboxError::BindingMismatch)
    );
    let mut changed_scope = serde_json::to_value(&original).unwrap();
    changed_scope["scope"] = json!(other_incarnation);
    let changed_scope = serde_json::from_value(changed_scope).unwrap();
    assert_eq!(
        writer.apply(&changed_scope, &writes),
        Err(InboxError::BindingMismatch)
    );
    let invalid = intent("load", "cut", &[1, 1]);
    assert_eq!(
        writer.apply(&invalid, &writes),
        Err(InboxError::InvalidIntent)
    );
    assert_eq!(writer.effect_count().unwrap(), 0);
    assert!(writer.apply(&original, &writes).is_ok());
    assert_eq!(
        writer.apply(&original, &subset),
        Err(InboxError::BindingMismatch)
    );
}

#[test]
fn concurrent_writers_arbitrate_the_operation_and_materializations() {
    let scratch = Scratch::new("destination-inbox-race");
    let scope_digest = scope("first").digest();
    let writes = writes();
    let first = intent("load", "original", &[1, 2]);
    let cases = [
        (first.clone(), None),
        (
            intent("load", "different", &[3, 4]),
            Some(InboxError::OperationConflict),
        ),
        (
            intent("regrouped", "different", &[3, 2]),
            Some(InboxError::ApplicationConflict),
        ),
    ];
    for (i, (other, conflict)) in cases.into_iter().enumerate() {
        let path = scratch.path().join(format!("inbox-{i}.sqlite"));
        let reader = Inbox::initialize(&path, &scope_digest, &writes).unwrap();
        let [first_writer, other_writer] =
            [(); 2].map(|()| Inbox::open_writer(&path, &scope_digest, &writes).unwrap());
        let start = Barrier::new(2);
        let [a, b] = thread::scope(|threads| {
            let [a, b] =
                [(first_writer, &first), (other_writer, &other)].map(|(mut writer, intent)| {
                    let start = &start;
                    let writes = &writes;
                    threads.spawn(move || {
                        start.wait();
                        writer.apply(intent, writes)
                    })
                });
            [a.join().unwrap(), b.join().unwrap()]
        });
        assert_eq!(reader.effect_count().unwrap(), 2);
        match (a, b, conflict) {
            (Ok(a), Ok(b), None) => {
                assert_eq!(a, b);
                assert_eq!(reader.lookup(&first).unwrap(), Some(a));
            }
            (Ok(a), Err(b), Some(expected)) => {
                assert_eq!(b, expected);
                assert_eq!(reader.lookup(&first).unwrap(), Some(a));
            }
            (Err(a), Ok(b), Some(expected)) => {
                assert_eq!(a, expected);
                assert_eq!(reader.lookup(&other).unwrap(), Some(b));
            }
            result => panic!("unexpected race result: {result:?}"),
        }
    }
}

#[test]
fn late_conflict_and_sql_failure_roll_back_terminal_and_earlier_effects() {
    let scratch = Scratch::new("destination-inbox-rollback");
    let path = scratch.path().join("inbox.sqlite");
    let scope_digest = scope("first").digest();
    let writes = writes();
    let mut writer = Inbox::initialize(&path, &scope_digest, &writes).unwrap();
    let reader = Inbox::open_reader(&path, &scope_digest, &writes).unwrap();
    let prior = intent("prior", "prior", &[2]);
    let regroup = intent("regroup", "regroup", &[1, 2]);
    writer.apply(&prior, &writes).unwrap();
    assert_eq!(
        writer.apply(&regroup, &writes),
        Err(InboxError::ApplicationConflict)
    );
    assert_eq!(reader.lookup(&regroup).unwrap(), None);
    assert_eq!(reader.effect_count().unwrap(), 1);

    writer
        .conn
        .execute_batch(
            "CREATE TRIGGER fail_second_delivery BEFORE INSERT ON inbox_delivery
         WHEN NEW.ordinal = 1 BEGIN SELECT RAISE(ABORT, 'internal secret test marker'); END;",
        )
        .unwrap();
    let next = intent("next", "next", &[1, 3]);
    let error = writer.apply(&next, &writes).unwrap_err();
    assert_eq!(error, InboxError::Sqlite);
    assert!(!format!("{error:?} {error}").contains("secret"));
    assert_eq!(reader.lookup(&next).unwrap(), None);
    assert_eq!(reader.effect_count().unwrap(), 1);
    writer
        .conn
        .execute_batch("DROP TRIGGER fail_second_delivery;")
        .unwrap();
    assert_eq!(writer.apply(&next, &writes).unwrap().changed_rows(), 2);
    assert_eq!(reader.effect_count().unwrap(), 3);
}

#[test]
fn lookup_and_replay_fail_closed_on_inconsistent_terminal_or_delivery() {
    let scratch = Scratch::new("destination-inbox-integrity");
    let scope_digest = scope("first").digest();
    let writes = writes();
    let original = intent("load", "cut", &[1, 2]);
    for (i, corruption) in [
        "UPDATE inbox_terminal SET confirmation = replace(confirmation, '\"changed_rows\":2', '\"changed_rows\":3')",
        "UPDATE inbox_delivery SET ordinal = 4 WHERE ordinal = 1",
        "UPDATE inbox_delivery SET materialization = 'wrong' WHERE ordinal = 1",
        "DELETE FROM inbox_delivery WHERE ordinal = 1",
        "INSERT INTO inbox_delivery VALUES ('load', 2, 'extra')",
        "PRAGMA foreign_keys = OFF; DELETE FROM inbox_terminal",
    ].into_iter().enumerate() {
        let path = scratch.path().join(format!("inbox-{i}.sqlite"));
        let mut writer = Inbox::initialize(&path, &scope_digest, &writes).unwrap();
        let reader = Inbox::open_reader(&path, &scope_digest, &writes).unwrap();
        writer.apply(&original, &writes).unwrap();
        let changed = intent("load", "other-cut", &[1, 2]);
        assert_eq!(reader.lookup(&changed), Err(InboxError::OperationConflict));
        assert_eq!(writer.apply(&changed, &writes), Err(InboxError::OperationConflict));
        writer.conn.execute_batch(corruption).unwrap();
        assert_eq!(reader.lookup(&original), Err(InboxError::InconsistentTerminal));
        let changes = writer.conn.total_changes();
        assert_eq!(writer.apply(&original, &writes), Err(InboxError::InconsistentTerminal));
        assert_eq!(writer.conn.total_changes(), changes);
    }
}

#[test]
fn durable_stop_refuses_late_delivery_and_preserves_unrelated_work() {
    let scratch = Scratch::new("destination-inbox-stop");
    let path = scratch.path().join("inbox.sqlite");
    let scope = scope("first").digest();
    let writes = writes();
    let original = intent("load", "cut", &[1, 2]);
    let mut writer = Inbox::initialize(&path, &scope, &writes).unwrap();
    let mut reader = Inbox::open_reader(&path, &scope, &writes).unwrap();
    assert_eq!(reader.terminal(&original).unwrap(), None);
    assert_eq!(
        reader.stop_if_undelivered(&original, &writes),
        Err(InboxError::ReadOnly)
    );
    let subset = WriteSet::new(writes.namespace().clone(), &writes.scopes()[..1]).unwrap();
    assert_eq!(
        writer.stop_if_undelivered(&original, &subset),
        Err(InboxError::BindingMismatch)
    );
    let stopped = writer.stop_if_undelivered(&original, &writes).unwrap();
    assert!(
        matches!(&stopped, InboxTerminal::Stopped { assessment_digest } if valid_digest(assessment_digest))
    );
    drop(writer);
    assert_eq!(reader.terminal(&original).unwrap(), Some(stopped.clone()));
    assert_eq!(reader.lookup(&original).unwrap(), None);
    let mut delayed = Inbox::open_writer(&path, &scope, &writes).unwrap();
    assert_eq!(
        delayed.stop_if_undelivered(&original, &writes).unwrap(),
        stopped
    );
    assert_eq!(
        delayed.apply(&original, &writes),
        Err(InboxError::OperationStopped)
    );
    assert_eq!(
        delayed.apply(&intent("load", "another-cut", &[3]), &writes),
        Err(InboxError::OperationConflict)
    );
    assert_eq!(delayed.conn.total_changes(), 0);
    assert_eq!(reader.effect_count().unwrap(), 0);
    let other = intent("other", "other-cut", &[3]);
    let delivery = delayed.apply(&other, &writes).unwrap();
    let changes = delayed.conn.total_changes();
    assert_eq!(
        delayed.stop_if_undelivered(&other, &writes).unwrap(),
        InboxTerminal::Delivered(delivery)
    );
    assert_eq!(delayed.conn.total_changes(), changes);
    assert_eq!(reader.effect_count().unwrap(), 1);
}

#[test]
fn concurrent_delivery_and_stop_have_one_terminal_decision() {
    let scratch = Scratch::new("destination-inbox-stop-race");
    let path = scratch.path().join("inbox.sqlite");
    let scope = scope("first").digest();
    let writes = &writes();
    let original = &intent("load", "cut", &[1, 2]);
    let mut stopper = Inbox::initialize(&path, &scope, writes).unwrap();
    let mut writer = Inbox::open_writer(&path, &scope, writes).unwrap();
    let start = Barrier::new(2);
    let (delivery, terminal) = thread::scope(|threads| {
        let delivery = threads.spawn(|| {
            start.wait();
            writer.apply(original, writes)
        });
        start.wait();
        let stop = stopper.stop_if_undelivered(original, writes).unwrap();
        (delivery.join().unwrap(), stop)
    });
    let reader = Inbox::open_reader(&path, &scope, writes).unwrap();
    assert_eq!(reader.terminal(original).unwrap().as_ref(), Some(&terminal));
    match terminal {
        InboxTerminal::Delivered(receipt) => {
            assert_eq!(delivery, Ok(receipt));
            assert_eq!(reader.effect_count().unwrap(), 2);
        }
        InboxTerminal::Stopped { .. } => {
            assert_eq!(delivery, Err(InboxError::OperationStopped));
            assert_eq!(reader.effect_count().unwrap(), 0);
        }
    }
}

#[test]
fn corrupt_stop_is_not_evidence_and_failed_stop_rolls_back() {
    let scratch = Scratch::new("destination-inbox-stop-corrupt");
    let scope = scope("first").digest();
    let writes = writes();
    let original = intent("load", "cut", &[1, 2]);
    for (index, corruption) in [
        "UPDATE inbox_terminal SET stop_digest = 'invalid'",
        "INSERT INTO inbox_delivery VALUES ('load', 0, 'unexpected-effect')",
    ]
    .into_iter()
    .enumerate()
    {
        let path = scratch.path().join(format!("inbox-{index}.sqlite"));
        let mut writer = Inbox::initialize(&path, &scope, &writes).unwrap();
        writer.conn.execute_batch("CREATE TRIGGER corrupt_stop AFTER INSERT ON inbox_terminal
          WHEN NEW.stop_digest IS NOT NULL BEGIN UPDATE inbox_terminal SET stop_digest = 'invalid'; END;").unwrap();
        assert_eq!(
            writer.stop_if_undelivered(&original, &writes),
            Err(InboxError::InconsistentTerminal)
        );
        assert_eq!(writer.terminal(&original).unwrap(), None);
        writer
            .conn
            .execute_batch("DROP TRIGGER corrupt_stop")
            .unwrap();
        writer.stop_if_undelivered(&original, &writes).unwrap();
        writer.conn.execute_batch(corruption).unwrap();
        let reader = Inbox::open_reader(&path, &scope, &writes).unwrap();
        assert_eq!(
            reader.terminal(&original),
            Err(InboxError::InconsistentTerminal)
        );
        assert_eq!(
            writer.apply(&original, &writes),
            Err(InboxError::InconsistentTerminal)
        );
        assert_eq!(
            writer.stop_if_undelivered(&original, &writes),
            Err(InboxError::InconsistentTerminal)
        );
    }
}
