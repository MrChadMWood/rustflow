//! Real retained/cold-reconciled fixture; see test_cold_publication.py.
use super::*;

#[test]
#[ignore = "requires a genuine native retained/cold-reconciled effect fixture"]
fn cold_effect_publication_authority_and_rollback() {
    let path = std::path::PathBuf::from(std::env::var_os("RUSTFLOW_EFFECT_FIXTURE").unwrap());
    let p = flow_model::profile::parse(
        &std::fs::read(std::env::var_os("RUSTFLOW_EFFECT_PROFILE").unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let command: Value = serde_json::from_slice(
        &std::fs::read(std::env::var_os("RUSTFLOW_PUBLICATION_COMMAND").unwrap()).unwrap(),
    )
    .unwrap();
    let root = Root::open(&path, false).unwrap();
    let owner = Owner::acquire(&root, false).unwrap();
    let guard = ContentGuard::shared(&root, false).unwrap();
    let mut c = sqlite::connect(&root.sqlite_path().unwrap(), &p, true, false).unwrap();
    sqlite::validate_schema(&c).unwrap();
    let call = |c: &mut Connection| {
        let op = read_operation::Operation::begin_at_root(c, &p, &root, std::time::Instant::now())
            .unwrap();
        let result = recover(&root, &owner, &guard, c, &p, &command, "first");
        op.finish(c, result)
    };
    let original = task_proposals::controls::image(&c);
    if std::env::var_os("RUSTFLOW_PUBLICATION_CRASH").is_some() {
        let marker = path.parent().unwrap().join("publication-crash-reached");
        c.update_hook(Some(
            move |action: rusqlite::hooks::Action, _db: &str, table: &str, _row: i64| {
                // The completion projection is inserted after output/completion
                // facts and terminal admission state, before transaction commit.
                if action == rusqlite::hooks::Action::SQLITE_INSERT && table == "task_completions" {
                    std::fs::write(&marker, b"TASK_COMPLETION_ROW_INSERTED\n").unwrap();
                    std::process::exit(86);
                }
            },
        ))
        .unwrap();
        let result = call(&mut c);
        panic!("crash gate not reached: {result:?}");
    }
    // Fault injection may remove referenced immutable rows; the native reader,
    // rather than SQLite's mutation constraint, is the gate under test.
    c.execute_batch("PRAGMA foreign_keys=OFF").unwrap();
    // Each corrupt candidate is isolated; the unmodified fixture later succeeds
    // through exactly the same preparation and publication writer.
    for (name, sql, expected) in [
        (
            "forged_generation_reset",
            "UPDATE facts SET owner_generation=(SELECT owner_generation FROM facts WHERE kind='TASK_COMPLETION_PROPOSAL_RETAINED') WHERE kind='OWNER_ACQUIRED' AND sequence>(SELECT max(sequence) FROM facts WHERE kind='TASK_COMPLETION_PROPOSAL_RETAINED'); UPDATE workspace_header SET generation=(SELECT owner_generation FROM facts WHERE kind='TASK_COMPLETION_PROPOSAL_RETAINED')",
            "CORRUPT_STORE",
        ),
        (
            "overlapping_owner_projection",
            "UPDATE read_projection_versions SET valid_to=valid_to+1 WHERE entity_key='workspace' AND valid_from=(SELECT min(sequence) FROM facts WHERE kind='EXTERNAL_EFFECT_RECONCILIATION_OWNER_V1')",
            "CORRUPT_STORE",
        ),
        (
            "missing_observer_role",
            "DELETE FROM facts WHERE sequence=(SELECT min(sequence) FROM facts WHERE kind='EXTERNAL_EFFECT_RECONCILIATION_OWNER_V1')",
            "CORRUPT_STORE",
        ),
        (
            "foreign_owner_incarnation",
            "UPDATE facts SET incarnation='incarnation:r128:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee' WHERE kind='OWNER_ACQUIRED' AND sequence>(SELECT max(sequence) FROM facts WHERE kind='TASK_COMPLETION_PROPOSAL_RETAINED')",
            "CORRUPT_STORE",
        ),
        (
            "nonmonotonic_owner",
            "UPDATE facts SET owner_generation=owner_generation+1 WHERE kind='OWNER_ACQUIRED' AND sequence>(SELECT max(sequence) FROM facts WHERE kind='TASK_COMPLETION_PROPOSAL_RETAINED')",
            "CORRUPT_STORE",
        ),
        (
            "unrelated_execution",
            "UPDATE facts SET kind='WORKFLOW_INVOCATION_SEGMENT_ACQUIRED' WHERE sequence=(SELECT max(sequence) FROM facts WHERE kind='EXTERNAL_EFFECT_RECONCILIATION_OWNER_V1')",
            "CORRUPT_STORE",
        ),
        (
            "missing_observation_projection",
            "DELETE FROM read_projection_versions WHERE entity_key LIKE 'effect:%:EXTERNAL_EFFECT_OBSERVED_V1'",
            "CORRUPT_STORE",
        ),
        (
            "missing_owner_projection",
            "DELETE FROM read_projection_versions WHERE entity_key='workspace' AND valid_from=(SELECT min(sequence) FROM facts WHERE kind='EXTERNAL_EFFECT_RECONCILIATION_OWNER_V1')",
            "CORRUPT_STORE",
        ),
        (
            "missing_producer_owner",
            "DELETE FROM facts WHERE sequence=(SELECT max(sequence) FROM facts WHERE kind='OWNER_ACQUIRED' AND sequence<(SELECT min(sequence) FROM facts WHERE kind='TASK_ADMITTED'))",
            "CORRUPT_STORE",
        ),
        (
            "damaged_proposal",
            "UPDATE facts SET body_digest='sha256:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee' WHERE kind='TASK_COMPLETION_PROPOSAL_RETAINED'",
            "CORRUPT_STORE",
        ),
    ] {
        c.execute_batch("SAVEPOINT damaged").unwrap();
        c.execute_batch(sql).unwrap();
        let damaged = task_proposals::controls::image(&c);
        assert_eq!(call(&mut c), Err(Error(expected)), "{name}");
        assert_eq!(
            task_proposals::controls::image(&c),
            damaged,
            "{name} mutated state"
        );
        c.execute_batch("ROLLBACK TO damaged; RELEASE damaged")
            .unwrap();
        assert_eq!(task_proposals::controls::image(&c), original);
        println!("reached {name}: {expected}");
    }
    for (name, field, replacement) in [
        (
            "wrong_prior_generation",
            "previous_owner_generation",
            Value::String("1".into()),
        ),
        (
            "wrong_operation",
            "operation_id",
            Value::String(
                "effect:sha256:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
                    .into(),
            ),
        ),
        (
            "wrong_dispatch",
            "dispatch_sequence",
            Value::String("1".into()),
        ),
        (
            "foreign_command",
            "command_id",
            Value::String("command:r128:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee".into()),
        ),
        ("foreign_binding", "binding", Value::Null),
        (
            "wrong_evidence_cut",
            "evidence_cut",
            Value::String("1".into()),
        ),
    ] {
        c.execute_batch("SAVEPOINT forged").unwrap();
        let (sequence,raw):(i64,Vec<u8>) = c.query_row("SELECT sequence,canonical_body FROM facts WHERE kind='EXTERNAL_EFFECT_RECONCILIATION_OWNER_V1' ORDER BY sequence LIMIT 1",[],|r|Ok((r.get(0)?,r.get(1)?))).unwrap();
        let mut body: Value = serde_json::from_slice(&raw).unwrap();
        body[field] = replacement;
        let raw = canonical(&body, &p).unwrap();
        c.execute(
            "UPDATE facts SET canonical_body=?1,body_digest=?2 WHERE sequence=?3",
            params![raw, identity::blob_digest(&raw), sequence],
        )
        .unwrap();
        let forged = task_proposals::controls::image(&c);
        assert_eq!(call(&mut c), Err(Error("CORRUPT_STORE")), "{name}");
        assert_eq!(task_proposals::controls::image(&c), forged);
        c.execute_batch("ROLLBACK TO forged; RELEASE forged")
            .unwrap();
        println!("reached coherent {name}: CORRUPT_STORE");
    }
    c.execute_batch("PRAGMA foreign_keys=ON").unwrap();
    for (name, sql) in [
        (
            "after_authority",
            "CREATE TEMP TRIGGER publication_fault AFTER INSERT ON main.facts WHEN NEW.kind='TASK_RETAINED_PROPOSAL_PUBLISHED' BEGIN SELECT RAISE(ABORT,'publication authority reached'); END;",
        ),
        (
            "after_completion",
            "CREATE TEMP TRIGGER publication_fault AFTER INSERT ON main.facts WHEN NEW.kind='TASK_COMPLETED' BEGIN SELECT RAISE(ABORT,'completion reached'); END;",
        ),
        (
            "late_workspace_projection",
            "CREATE TEMP TRIGGER publication_fault AFTER INSERT ON main.read_projection_versions WHEN NEW.entity_key='workspace' BEGIN SELECT RAISE(ABORT,'final projection reached'); END;",
        ),
        (
            "commit",
            "CREATE TEMP TABLE publication_parent(id INTEGER PRIMARY KEY); CREATE TEMP TABLE publication_child(id INTEGER REFERENCES publication_parent(id) DEFERRABLE INITIALLY DEFERRED); CREATE TEMP TRIGGER publication_fault AFTER UPDATE ON main.workspace_header BEGIN INSERT INTO publication_child VALUES(1); END;",
        ),
    ] {
        c.execute_batch(sql).unwrap();
        assert_eq!(call(&mut c), Err(Error("STORAGE_IO")), "{name}");
        assert!(c.is_autocommit());
        assert_eq!(
            task_proposals::controls::image(&c),
            original,
            "rollback at {name}"
        );
        c.execute_batch("DROP TRIGGER publication_fault").unwrap();
        if name == "commit" {
            c.execute_batch("DROP TABLE publication_child; DROP TABLE publication_parent;")
                .unwrap();
        }
        println!("reached {name}: complete rollback");
    }
    let receipt = call(&mut c).unwrap();
    let committed = task_proposals::controls::image(&c);
    assert_eq!(call(&mut c).unwrap(), receipt);
    assert_eq!(task_proposals::controls::image(&c), committed);
    drop(c);
    drop(guard);
    drop(owner);
    let inspected = Snapshot::open(&path, &p)
        .unwrap()
        .task_completion(receipt["command_id"].as_str().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(inspected, receipt);
}
