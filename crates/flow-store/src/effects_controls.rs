//! Faults over a genuinely executed, uncertain native effect fixture. No
//! synthesized positive admission, launch, proposal or effect observation.
use super::*;

fn catalog(c: &Connection) -> Vec<(String, Vec<Vec<rusqlite::types::Value>>)> {
    let mut names = c.prepare("SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name").unwrap();
    let names = names
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    names
        .into_iter()
        .map(|name| {
            let mut query = c
                .prepare(&format!(
                    "SELECT * FROM \"{}\" ORDER BY rowid",
                    name.replace('"', "\"\"")
                ))
                .unwrap();
            let columns = query.column_count();
            let rows = query
                .query_map([], |r| {
                    (0..columns)
                        .map(|i| r.get(i))
                        .collect::<Result<Vec<rusqlite::types::Value>, _>>()
                })
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            (name, rows)
        })
        .collect()
}

#[test]
#[ignore = "requires the real native fixture from tests/fake_service/test_rollback.py"]
fn actual_effect_observation_transaction_faults_and_stale_owner() {
    let root_path = std::path::PathBuf::from(
        std::env::var_os("RUSTFLOW_EFFECT_FIXTURE").expect("native fixture required"),
    );
    let profile_path = std::env::var("RUSTFLOW_EFFECT_PROFILE").unwrap();
    let p = flow_model::profile::parse(&std::fs::read(profile_path).unwrap(), true).unwrap();
    let command = std::env::var("RUSTFLOW_EFFECT_COMMAND").unwrap();
    let operation_id = std::env::var("RUSTFLOW_EFFECT_OPERATION").unwrap();
    let root = Root::open(&root_path, false).unwrap();
    let owner = Owner::acquire(&root, false).unwrap();
    let guard = ContentGuard::shared(&root, false).unwrap();
    let header = header(&root, &p).unwrap().unwrap();
    let mut connection = sqlite::connect(&root.sqlite_path().unwrap(), &p, true, false).unwrap();
    sqlite::validate_schema(&connection).unwrap();
    check_header(&connection, &header, &p).unwrap();
    let prior = stamp(&connection).unwrap();
    let current = acquire_generation(&root, &owner, &mut connection, &p).unwrap();
    let mut store = Store {
        connection,
        _guard: guard,
        _owner: owner,
        root,
        profile: &p,
        stamp: current.clone(),
        owner_started: std::time::Instant::now(),
    };
    let initial = store
        .connection
        .query_row(
            "SELECT count(*) FROM facts WHERE kind='EXTERNAL_EFFECT_DISPATCH_POSSIBLE_V1'",
            [],
            |r| r.get::<_, i64>(0),
        )
        .unwrap();
    assert_eq!(initial, 1);
    let before = catalog(&store.connection);
    // An actually superseded generation must win over malformed observation
    // data. This is a stale handle stamp, not a forged successful owner record.
    store.stamp = prior;
    assert_eq!(
        store.reconcile_external_effect("bad", "bad", EffectCertainty::Applied, &Value::Null),
        Err(Error("STALE_OWNER"))
    );
    assert_eq!(catalog(&store.connection), before);
    store.stamp = current;
    let evidence = object!({"source":"independent-fake-service-ledger","committed":true});
    let mut stages = Vec::new();
    for (name, trigger) in [
        (
            "after_fact",
            "CREATE TEMP TRIGGER effect_fault AFTER INSERT ON main.facts WHEN NEW.kind='EXTERNAL_EFFECT_OBSERVED_V1' BEGIN SELECT RAISE(ABORT,'after effect fact'); END;",
        ),
        (
            "after_projection",
            "CREATE TEMP TRIGGER effect_fault AFTER INSERT ON main.read_projection_versions WHEN NEW.entity_key LIKE 'effect:%:EXTERNAL_EFFECT_OBSERVED_V1' BEGIN SELECT RAISE(ABORT,'after effect projection'); END;",
        ),
        (
            "at_commit",
            "CREATE TEMP TABLE effect_fault_parent(id INTEGER PRIMARY KEY); CREATE TEMP TABLE effect_fault_child(id INTEGER REFERENCES effect_fault_parent(id) DEFERRABLE INITIALLY DEFERRED); CREATE TEMP TRIGGER effect_fault AFTER UPDATE ON main.workspace_header BEGIN INSERT INTO effect_fault_child VALUES(1); END;",
        ),
    ] {
        store.connection.execute_batch(trigger).unwrap();
        let result = store.reconcile_external_effect(
            &command,
            &operation_id,
            EffectCertainty::Applied,
            &evidence,
        );
        assert_eq!(result, Err(Error("STORAGE_IO")), "named fault {name}");
        assert_eq!(
            catalog(&store.connection),
            before,
            "complete catalogue rollback at {name}"
        );
        assert!(
            store.connection.is_autocommit(),
            "transaction left open at {name}"
        );
        store
            .connection
            .execute_batch("DROP TRIGGER effect_fault;")
            .unwrap();
        if name == "at_commit" {
            assert_eq!(
                store
                    .connection
                    .query_row("SELECT count(*) FROM effect_fault_child", [], |r| r
                        .get::<_, i64>(0))
                    .unwrap(),
                0
            );
            store
                .connection
                .execute_batch("DROP TABLE effect_fault_child; DROP TABLE effect_fault_parent;")
                .unwrap();
        }
        stages.push(name);
    }
    // Same genuine operation succeeds once failpoints are removed: the failures
    // above cannot be credited to an unrelated earlier eligibility gate.
    let resolved = store
        .reconcile_external_effect(&command, &operation_id, EffectCertainty::Applied, &evidence)
        .unwrap();
    assert_eq!(resolved["certainty"], "CONFIRMED_APPLIED");
    let committed = catalog(&store.connection);
    store
        .reconcile_external_effect(&command, &operation_id, EffectCertainty::Applied, &evidence)
        .unwrap();
    assert_eq!(
        catalog(&store.connection),
        committed,
        "same-owner replay changed state"
    );
    let admissions = committed
        .iter()
        .find(|(name, _)| name == "runtime_admissions")
        .unwrap();
    assert_eq!(
        admissions,
        before
            .iter()
            .find(|(name, _)| name == "runtime_admissions")
            .unwrap()
    );
    drop(store);
    Store::reconcile_external_effect_at(
        &root_path,
        &p,
        &command,
        &operation_id,
        EffectCertainty::Applied,
        &evidence,
    )
    .unwrap();
    let result = object!({"faults":stages,"catalogue_rollback":"ALL_MAIN_TABLES_EQUAL","stale_owner_priority":"STALE_OWNER","same_owner_replay":"UNCHANGED","successor_owner_replay":"CONFIRMED_APPLIED"});
    std::fs::write(
        root_path.parent().unwrap().join("rollback-result.json"),
        serde_json::to_vec_pretty(&result).unwrap(),
    )
    .unwrap();
}
