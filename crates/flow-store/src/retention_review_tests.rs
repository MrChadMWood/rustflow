//! Real cut and root-recheck controls; only disposable native fixtures are altered.
use super::*;

fn pin(path: &Path, p: &OperationalProfile, digest: &str, action: RetentionPinAction) {
    let plan = Snapshot::open(path, p)
        .unwrap()
        .retention_pin_preview(&RetentionRoot::Blob(digest.into()), action)
        .unwrap();
    Store::set_retention_pin(path, p, &plan, action, &plan.confirmation).unwrap();
}

#[test]
fn retention_preview_inherits_exhausted_operation_without_mutation() {
    let p = profile();
    let path = fresh(&p, true);
    let bytes = b"metered retention preview";
    let digest = install(&path, &p, bytes);
    assert!(preview(&path, &p, &digest).protected_by.is_empty());
    let before = image(&path, &p);
    let snapshot = Snapshot::open(&path, &p).unwrap();
    let operation = snapshot.read_operation().unwrap();
    let remaining = read_operation::remaining_work(&snapshot.connection);
    read_operation::step(&snapshot.connection, remaining).unwrap();
    let result = snapshot.deletion_preview(&digest);
    assert_eq!(
        operation.finish(&snapshot.connection, result),
        Err(Error("RESOURCE_LIMIT"))
    );
    drop(snapshot);
    assert_eq!(image(&path, &p), before);
    let root = Root::open(&path, false).unwrap();
    assert_eq!(
        root.read(&artifacts::object_name(&digest).unwrap(), 100)
            .unwrap()
            .unwrap(),
        bytes
    );
}

#[test]
fn unknown_retention_real_future_and_superseded_versions() {
    for kind in ["fact", "projection", "projection-name"] {
        let p = profile();
        let path = fresh(&p, true);
        let bytes = b"retention cut control";
        let digest = install(&path, &p, bytes);
        let plan = preview(&path, &p, &digest);
        let old = Snapshot::open(&path, &p).unwrap();
        pin(&path, &p, &digest, RetentionPinAction::Pin);
        pin(&path, &p, &digest, RetentionPinAction::Unpin);
        let store = Store::open(&path, &p).unwrap();
        let sequences: Vec<i64> = store
            .connection
            .prepare(
                "SELECT sequence FROM facts WHERE kind='RETENTION_PIN_STATE' ORDER BY sequence",
            )
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(sequences.len(), 2);
        assert!(old.cut < sequences[0] && sequences[0] < sequences[1]);
        if kind == "fact" {
            store
                .connection
                .execute(
                    "UPDATE facts SET kind='RETENTION_FUTURE_ROOT' WHERE sequence=?1",
                    [sequences[0]],
                )
                .unwrap();
        } else if kind == "projection" {
            store.connection.execute("INSERT INTO read_projection_versions VALUES('retention-v1','RETENTION_FUTURE_ROOT','unknown',?1,?2,0,?3,?4)", params![sequences[0], sequences[1], b"{}".as_slice(), identity::blob_digest(b"{}")]).unwrap();
        } else {
            store.connection.execute("INSERT INTO read_projection_versions VALUES('retention-future','RETENTION_PIN_STATE','unknown',?1,?2,0,?3,?4)", params![sequences[0], sequences[1], b"{}".as_slice(), identity::blob_digest(b"{}")]).unwrap();
        }
        drop(store);
        // This is the actual guarded old snapshot and a real subsequent FK-bound
        // native fact. The proof passes the unknown gate but deliberately rejects
        // at its existing final current-cut recheck, not as a usable old plan.
        let operation = old.read_operation().unwrap();
        let result = retention::protected(&operation, &old.connection, &p, old.cut, &digest);
        assert_eq!(
            operation.finish(&old.connection, result),
            Err(Error("RETENTION_CUT_CHANGED")),
            "{kind} future"
        );
        drop(old);
        let before = image(&path, &p);
        let snapshot = Snapshot::open(&path, &p).unwrap();
        let operation = snapshot.read_operation().unwrap();
        let result =
            retention::protected(&operation, &snapshot.connection, &p, sequences[0], &digest);
        assert_eq!(
            operation.finish(&snapshot.connection, result),
            Err(Error("UNSUPPORTED_RETENTION_ROOT")),
            "{kind} exactly at cut"
        );
        assert_eq!(
            snapshot.deletion_preview(&digest).unwrap_err(),
            Error("UNSUPPORTED_RETENTION_ROOT"),
            "{kind} superseded"
        );
        drop(snapshot);
        assert!(
            matches!(
                BlobDeletion::confirm(&path, &p, &plan, &plan.confirmation),
                Err(Error("UNSUPPORTED_RETENTION_ROOT"))
            ),
            "{kind} final"
        );
        assert_eq!(image(&path, &p), before);
        let root = Root::open(&path, false).unwrap();
        assert_eq!(
            root.read(&artifacts::object_name(&digest).unwrap(), 100)
                .unwrap()
                .unwrap(),
            bytes
        );
    }
}

#[test]
fn malformed_known_pin_fact_and_projection_refuse() {
    let p = profile();
    let path = fresh(&p, true);
    let bytes = b"malformed pin value";
    let digest = install(&path, &p, bytes);
    pin(&path, &p, &digest, RetentionPinAction::Pin);
    pin(&path, &p, &digest, RetentionPinAction::Unpin);
    let plan = preview(&path, &p, &digest);
    let store = Store::open(&path, &p).unwrap();
    let (sequence, encoded): (i64, Vec<u8>) = store.connection.query_row(
        "SELECT sequence,canonical_body FROM facts WHERE kind='RETENTION_PIN_STATE' ORDER BY sequence DESC LIMIT 1", [], |r| Ok((r.get(0)?, r.get(1)?)),
    ).unwrap();
    let mut body: Value = serde_json::from_slice(&encoded).unwrap();
    body["value"]["pinned"] = "not-a-boolean".into();
    let encoded = canonical(&body, &p).unwrap();
    let checksum = identity::blob_digest(&encoded);
    store
        .connection
        .execute(
            "UPDATE facts SET canonical_body=?1,body_digest=?2 WHERE sequence=?3",
            params![encoded, checksum, sequence],
        )
        .unwrap();
    store.connection.execute("UPDATE read_projection_versions SET body=?1,body_digest=?2 WHERE projection_name='retention-v1' AND projection_version='RETENTION_PIN_STATE' AND valid_from=?3", params![encoded, checksum, sequence]).unwrap();
    drop(store);
    let before = image(&path, &p);
    let snapshot = Snapshot::open(&path, &p).unwrap();
    assert_eq!(
        snapshot.deletion_preview(&digest).unwrap_err(),
        Error("CORRUPT_STORE")
    );
    drop(snapshot);
    assert!(matches!(
        BlobDeletion::confirm(&path, &p, &plan, &plan.confirmation),
        Err(Error("CORRUPT_STORE"))
    ));
    assert_eq!(image(&path, &p), before);
    let root = Root::open(&path, false).unwrap();
    assert_eq!(
        root.read(&artifacts::object_name(&digest).unwrap(), 100)
            .unwrap()
            .unwrap(),
        bytes
    );
}

#[test]
fn known_pin_history_and_corrupt_projection_recheck() {
    let p = profile();
    let path = fresh(&p, true);
    let bytes = b"known pin version history";
    let digest = install(&path, &p, bytes);
    pin(&path, &p, &digest, RetentionPinAction::Pin);
    assert!(
        preview(&path, &p, &digest)
            .protected_by
            .contains(&"OPERATOR_PIN".to_owned())
    );
    pin(&path, &p, &digest, RetentionPinAction::Unpin);
    let plan = preview(&path, &p, &digest);
    assert!(plan.protected_by.is_empty());
    let store = Store::open(&path, &p).unwrap();
    assert_eq!(store.connection.execute("UPDATE read_projection_versions SET body=?1,body_digest=?2 WHERE projection_name='retention-v1' AND projection_version='RETENTION_PIN_STATE' AND valid_to IS NULL", params![b"{}".as_slice(), identity::blob_digest(b"{}")]).unwrap(), 1);
    drop(store);
    let before = image(&path, &p);
    let snapshot = Snapshot::open(&path, &p).unwrap();
    assert_eq!(
        snapshot.deletion_preview(&digest).unwrap_err(),
        Error("CORRUPT_STORE")
    );
    drop(snapshot);
    assert!(matches!(
        BlobDeletion::confirm(&path, &p, &plan, &plan.confirmation),
        Err(Error("CORRUPT_STORE"))
    ));
    assert_eq!(image(&path, &p), before);
    let root = Root::open(&path, false).unwrap();
    assert_eq!(
        root.read(&artifacts::object_name(&digest).unwrap(), 100)
            .unwrap()
            .unwrap(),
        bytes
    );
}
