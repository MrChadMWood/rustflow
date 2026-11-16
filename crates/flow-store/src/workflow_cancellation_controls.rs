//! Reached gates over the genuine native construction/workflow fixture.
use super::*;
use workflow_cancellations::controls::{self, Phase};

pub(super) struct Measured {
    work: usize,
    pub(super) batch_bytes: usize,
}

type Image = Vec<(String, Vec<Vec<rusqlite::types::Value>>)>;

pub(super) fn image(c: &Connection) -> Image {
    let mut names = c.prepare(
        "SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name",
    ).unwrap();
    let names: Vec<String> = names
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    names
        .into_iter()
        .map(|name| {
            // Names come from the admitted native catalog, not a public candidate.
            let mut statement = c
                .prepare(&format!("SELECT * FROM \"{name}\" ORDER BY rowid"))
                .unwrap();
            let columns = statement.column_count();
            let rows = statement
                .query_map([], |row| {
                    (0..columns)
                        .map(|column| row.get(column))
                        .collect::<rusqlite::Result<Vec<_>>>()
                })
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            (name, rows)
        })
        .collect()
}

pub(super) fn measure(store: &mut Store<'_>, workflow: &str, path: &str) -> Measured {
    let before = image(&store.connection);
    let owner = store.stamp();
    let operation =
        read_operation::Operation::begin(&store.connection, store.profile, Instant::now()).unwrap();
    let initial = read_operation::remaining_work(&store.connection);
    controls::arm();
    let result = store.cancel_unstarted_workflow_task(&owner, workflow, path);
    assert_eq!(result, Err(Error("CANCELLATION_PREPARATION_PROBE")));
    let (remaining, batch_bytes) = controls::take();
    assert_eq!(
        operation.finish(&store.connection, result),
        Err(Error("CANCELLATION_PREPARATION_PROBE"))
    );
    assert_eq!(image(&store.connection), before);
    Measured {
        work: initial - remaining,
        batch_bytes,
    }
}

pub(super) fn verify<'p>(
    store: &mut Store<'p>,
    normal: &'p OperationalProfile,
    short: &'p OperationalProfile,
    exact: &'p OperationalProfile,
    workflow: &str,
    path: &str,
    measured: Measured,
) {
    let owner = store.stamp();
    let before = image(&store.connection);
    assert!(measured.work > 0 && measured.batch_bytes > 1);
    // Cold outer operations inherit their remaining budget into the writer.
    for allowed in [measured.work - 1, 0] {
        let operation =
            read_operation::Operation::begin(&store.connection, normal, Instant::now()).unwrap();
        let available = read_operation::remaining_work(&store.connection);
        read_operation::step(&store.connection, available - allowed).unwrap();
        controls::reset_phase();
        let result = store.cancel_unstarted_workflow_task(&owner, workflow, path);
        assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
        assert_eq!(
            operation.finish(&store.connection, result),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_ne!(controls::phase(), Some(Phase::FactWritten));
        assert_ne!(controls::phase(), Some(Phase::ReceiptWritten));
        assert_eq!(image(&store.connection), before);
    }
    // These are deliberately injected diagnostic ceilings with the SAME
    // identity, not valid public profiles or evidence of smaller-profile support.
    store.profile = short;
    controls::reset_phase();
    assert_eq!(
        store.cancel_unstarted_workflow_task(&owner, workflow, path),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(controls::phase(), Some(Phase::BatchBudget));
    assert_eq!(image(&store.connection), before);
    store.profile = normal;
    // TEMP triggers affect only this fixture connection, never the main catalog.
    // The phase marker proves the specific earlier write actually occurred.
    for (trigger, phase) in [
        (
            "CREATE TEMP TRIGGER cancellation_abort BEFORE INSERT ON intents WHEN NEW.operation='cancel_unstarted_workflow_task' BEGIN SELECT RAISE(ABORT,'after cancellation fact'); END;",
            Phase::FactWritten,
        ),
        (
            "CREATE TEMP TRIGGER cancellation_abort BEFORE UPDATE ON workspace_header WHEN NEW.last_sequence>OLD.last_sequence BEGIN SELECT RAISE(ABORT,'after cancellation receipt'); END;",
            Phase::ReceiptWritten,
        ),
        (
            "CREATE TEMP TRIGGER cancellation_abort BEFORE INSERT ON read_projection_versions WHEN NEW.projection_name='metadata' AND NEW.entity_key='workspace' AND EXISTS(SELECT 1 FROM facts WHERE kind='WORKFLOW_TASK_CANCELED_UNSTARTED' AND sequence=NEW.valid_from) AND (SELECT last_sequence FROM workspace_header)=NEW.valid_from BEGIN SELECT RAISE(ABORT,'after cancellation fact and advanced header'); END;",
            Phase::ReceiptWritten,
        ),
    ] {
        store.connection.execute_batch(trigger).unwrap();
        controls::reset_phase();
        let result = store.cancel_unstarted_workflow_task(&owner, workflow, path);
        assert_eq!(result, Err(Error("STORAGE_IO")));
        assert_eq!(controls::phase(), Some(phase));
        store
            .connection
            .execute_batch("DROP TRIGGER cancellation_abort")
            .unwrap();
        assert_eq!(image(&store.connection), before);
    }
    let database = store.root.sqlite_path().unwrap();
    let workspace = database.parent().unwrap();
    let historical = Snapshot::open(workspace, normal).unwrap();
    let earlier = historical.summary().unwrap();
    store.profile = exact;
    let operation =
        read_operation::Operation::begin(&store.connection, normal, Instant::now()).unwrap();
    let available = read_operation::remaining_work(&store.connection);
    read_operation::step(&store.connection, available - measured.work).unwrap();
    let receipt = store
        .cancel_unstarted_workflow_task(&owner, workflow, path)
        .unwrap();
    operation.finish(&store.connection, Ok(())).unwrap();
    store.profile = normal;
    assert_eq!(receipt["state"], "CANCELED");
    super::discovery_controls::assert_family_workspace_cut(store, &receipt);
    assert_eq!(historical.summary().unwrap(), earlier);
    let mut reopened = Snapshot::open(workspace, normal).unwrap();
    reopened.cut = historical.cut;
    assert_eq!(reopened.summary().unwrap(), earlier);
    assert_eq!(historical.connection.total_changes(), 0);
    assert_eq!(reopened.connection.total_changes(), 0);
    let after = image(&store.connection);
    assert_ne!(after, before);
    assert_eq!(
        store.workflow_task_cancellation(workflow, path).unwrap(),
        Some(receipt.clone())
    );
    assert_eq!(
        store
            .cancel_unstarted_workflow_task(&owner, workflow, path)
            .unwrap(),
        receipt
    );
    assert_eq!(image(&store.connection), after);
    assert_eq!(
        store
            .prepare_workflow_keyed_expansion(workflow, path, &event("command", 244))
            .err()
            .map(|e| e.0),
        Some("WORKFLOW_TASK_CANCELED")
    );
    assert_eq!(
        store
            .prepare_workflow_keyed_expansion(workflow, "down", &event("command", 244))
            .err()
            .map(|e| e.0),
        Some("WORKFLOW_PARENT_NOT_COMPLETE")
    );
    assert_eq!(image(&store.connection), after);
}
