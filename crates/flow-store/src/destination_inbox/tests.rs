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
