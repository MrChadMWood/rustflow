//! Reached transaction controls over genuine native workflow intent.
use super::*;
use crate::storage_format;
use std::cell::Cell;

thread_local! {
    static REQUESTED: Cell<bool> = const { Cell::new(false) };
    static REACHED: Cell<u8> = const { Cell::new(0) };
    static BATCH: Cell<usize> = const { Cell::new(0) };
    static EXPIRE: Cell<bool> = const { Cell::new(false) };
}

pub(crate) fn requested() -> bool {
    REQUESTED.get()
}
pub(crate) fn budget_reached(bytes: usize) {
    if requested() {
        BATCH.set(bytes);
    }
}
pub(crate) fn stage(c: &Connection, stage: u8) {
    if !requested() {
        return;
    }
    assert!(c.query_row("SELECT EXISTS(SELECT 1 FROM facts WHERE kind='OWNER_ACQUIRED' AND owner_generation=(SELECT generation+1 FROM workspace_header)) OR EXISTS(SELECT 1 FROM facts WHERE kind='WORKFLOW_INVOCATION_SEGMENT_ACQUIRED')",[],|r|r.get::<_,bool>(0)).unwrap());
    REACHED.set(REACHED.get() | (1 << stage));
}

pub(crate) fn before_commit(now: ClockObservation, p: &OperationalProfile) -> ClockObservation {
    if !EXPIRE.take() {
        return now;
    }
    assert_eq!(
        REACHED.get(),
        14,
        "expiry must reach owner, authority and header/projection writes"
    );
    let mut raw = now.observation().clone();
    let lower =
        flow_model::worker::unsigned(raw["lower_bound_ms"].as_str().unwrap()).unwrap() + 60000;
    raw["lower_bound_ms"] = lower.to_string().into();
    raw["upper_bound_ms"] = (lower + 10).to_string().into();
    ClockObservation::parse(&raw, p).unwrap()
}

fn image(c: &Connection) -> Vec<(String, Vec<Vec<String>>)> {
    let tables = c.prepare("SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name").unwrap()
        .query_map([],|r|r.get::<_,String>(0)).unwrap().collect::<Result<Vec<_>,_>>().unwrap();
    tables
        .into_iter()
        .map(|table| {
            let mut statement = c
                .prepare(&format!("SELECT * FROM \"{table}\" ORDER BY rowid"))
                .unwrap();
            let columns = statement.column_count();
            let rows = statement
                .query_map([], |r| {
                    Ok((0..columns)
                        .map(|i| format!("{:?}", r.get_ref(i).unwrap()))
                        .collect())
                })
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            (table, rows)
        })
        .collect()
}

pub(crate) fn enable(store: &Store<'_>) {
    let path = store.root.path("format.json");
    let mut format =
        json::parse(&std::fs::read(&path).unwrap()[5..], store.profile.limits).unwrap();
    for key in [
        storage_format::INVOCATION_BUDGET,
        storage_format::INVOCATION_CLOCK_DOMAIN,
        storage_format::INVOCATION_EXECUTION,
        storage_format::INVOCATION_RECOVERY,
        storage_format::INVOCATION_CANCEL_RECOVERY,
        storage_format::EXPANSION_CHILDREN,
        storage_format::EXPANSION_FAMILIES,
        storage_format::FINALIZATION_RECOVERY,
        storage_format::CLOSED_FINALIZATION_RECOVERY,
        storage_format::TASK_UNKNOWN_RECONCILIATION,
        storage_format::TASK_PROPOSAL_RETENTION,
        storage_format::TASK_RETAINED_PUBLICATION,
    ] {
        format["record_contracts"]["required_contracts"][key] = object!(1);
    }
    format["record_contracts_digest"] = storage_format::digest(&format["record_contracts"])
        .unwrap()
        .into();
    let mut genesis = file_outputs::read_fact(
        &store.connection,
        store.profile,
        1,
        "WORKSPACE_INITIALIZED",
        format["workspace_id"].as_str().unwrap(),
    )
    .unwrap();
    genesis["record_contracts"] = format["record_contracts"].clone();
    genesis["record_contracts_digest"] = format["record_contracts_digest"].clone();
    let bytes = canonical(&genesis, store.profile).unwrap();
    store
        .connection
        .execute(
            "UPDATE facts SET canonical_body=?1,body_digest=?2 WHERE sequence=1",
            params![bytes, identity::blob_digest(&bytes)],
        )
        .unwrap();
    let mut bytes = storage_format::HEADER_MAGIC.to_vec();
    bytes.extend(canonical(&format, store.profile).unwrap());
    std::fs::write(path, bytes).unwrap();
}

fn run(
    store: &mut Store<'_>,
    p: &OperationalProfile,
    command: &Value,
) -> Result<OwnerStamp, Error> {
    let operation =
        read_operation::Operation::begin(&store.connection, p, std::time::Instant::now())?;
    let result = acquire(
        &store.root,
        &store._owner,
        &store._guard,
        &mut store.connection,
        p,
        command,
    );
    operation.finish(&store.connection, result)
}

pub(crate) fn check(store: &mut Store<'_>, base: &Value) {
    enable(store);
    let p = store.profile;
    let mut command = base.clone();
    command["arguments"]["invocation_policy"] = object!({"version":2,"clock_kind":flow_model::invocation_budget::BOUND_CLOCK_KIND,
        "maximum_segments":"3","overall_deadline_ms":"30000","segment_deadline_ms":"10000","recovery":"QUIESCENT_NEVER_ADMITTED:1"});
    let mut commands = object!({"up":format!("command:r128:{}","d".repeat(32)),"down":format!("command:r128:{}","e".repeat(32))});
    task_unknown::controls::handler_commands(&mut commands);
    store
        .begin_workflow(&command, &format!("run:r128:{}", "f".repeat(32)), &commands)
        .unwrap();
    let before = image(&store.connection);
    for (trigger, reached) in [
        (
            "BEFORE INSERT ON facts WHEN NEW.kind='WORKFLOW_INVOCATION_SEGMENT_ACQUIRED'",
            2,
        ),
        (
            "BEFORE INSERT ON read_projection_versions WHEN NEW.entity_key='workspace' AND EXISTS(SELECT 1 FROM facts WHERE kind='WORKFLOW_INVOCATION_SEGMENT_ACQUIRED')",
            6,
        ),
    ] {
        REACHED.set(0);
        store.connection.execute_batch(&format!("CREATE TEMP TRIGGER successor_abort {trigger} BEGIN SELECT RAISE(ABORT,'reached successor write'); END")).unwrap();
        assert_eq!(run(store, p, &command), Err(Error("STORAGE_IO")));
        assert_eq!(REACHED.get(), reached);
        store
            .connection
            .execute_batch("DROP TRIGGER successor_abort")
            .unwrap();
        assert_eq!(image(&store.connection), before);
    }
    EXPIRE.set(true);
    REACHED.set(0);
    assert_eq!(
        run(store, p, &command),
        Err(Error("INVOCATION_BUDGET_EXPIRED"))
    );
    assert!(!EXPIRE.get());
    assert_eq!(image(&store.connection), before);
    let batch = BATCH.get();
    assert!(batch > 0);
    let mut diagnostic = p.clone();
    diagnostic.payload["limits"]["transaction_batch_events"] = "1".into();
    assert_eq!(
        run(store, &diagnostic, &command),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(image(&store.connection), before);
    diagnostic.payload["limits"]["transaction_batch_events"] = "2".into();
    // Native clock text has stable width over this bounded test; short/exact
    // byte controls consume the actual freshly prepared batch charge.
    diagnostic.payload["limits"]["transaction_batch_bytes"] = (batch - 1).to_string().into();
    assert_eq!(
        run(store, &diagnostic, &command),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(image(&store.connection), before);
    diagnostic.payload["limits"]["transaction_batch_bytes"] = batch.to_string().into();
    assert_eq!(
        BATCH.get(),
        batch,
        "one-short bytes must use the measured fresh batch"
    );
    let acquired = run(store, &diagnostic, &command).unwrap();
    assert_eq!(
        BATCH.get(),
        batch,
        "exact bytes must use the measured fresh batch"
    );
    assert_eq!(acquired.generation, store.stamp.generation + 1);
    store.stamp = acquired;
    let initial = workflows::initial(
        &store.connection,
        p,
        command["command_id"].as_str().unwrap(),
    )
    .unwrap()
    .unwrap();
    let segment = current(&store.connection, p, &initial, &store.stamp).unwrap();
    assert_eq!(segment.index, 2);
    assert_eq!(
        at_cut(
            &store.connection,
            p,
            &initial,
            number(&initial["committed_sequence"]).unwrap()
        )
        .unwrap()
        .index,
        1
    );
    let (sequence, bytes): (i64, Vec<u8>) = store
        .connection
        .query_row(
            "SELECT sequence,canonical_body FROM facts WHERE kind=?1",
            [KIND],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    let body = json::parse(&bytes, p.limits).unwrap();
    for (pointer, value) in [
        (
            "/previous/budget_digest",
            object!("sha256:ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"),
        ),
        ("/segment_index", object!("3")),
        ("/previous_owner_generation", object!("999")),
        ("/evidence_cut", object!("1")),
        ("/deadline_lower_ms", object!("1")),
    ] {
        store
            .connection
            .execute_batch("SAVEPOINT corrupt_successor")
            .unwrap();
        let mut corrupt = body.clone();
        *corrupt.pointer_mut(pointer).unwrap() = value;
        let bytes = canonical(&corrupt, p).unwrap();
        store
            .connection
            .execute(
                "UPDATE facts SET canonical_body=?1,body_digest=?2 WHERE sequence=?3",
                params![bytes, identity::blob_digest(&bytes), sequence],
            )
            .unwrap();
        let operation =
            read_operation::Operation::begin(&store.connection, p, std::time::Instant::now())
                .unwrap();
        let result = at_cut(&store.connection, p, &initial, sequence);
        assert!(
            operation.finish(&store.connection, result).is_err(),
            "{pointer}"
        );
        store
            .connection
            .execute_batch("ROLLBACK TO corrupt_successor; RELEASE corrupt_successor")
            .unwrap();
    }
    assert_eq!(
        store
            .connection
            .query_row("SELECT count(*) FROM runtime_admissions", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
}

/// The genuine recovery fixture under a 10 s segment and 30 s overall bound.
/// Its proof phases assert state, not elapsed time, so the invocation clock is
/// frozen: real boottime spent on a loaded host must not expire the segment
/// between acquisition and the admissions that follow it. Expiry is proven
/// explicitly by [`before_commit`].
fn recovery_fixture() {
    let _clock = invocation_budgets::frozen_clock::freeze();
    REQUESTED.set(true);
    super::super::dependency_tests::invocation_recovery_fixture();
    REQUESTED.set(false);
}

#[test]
fn successor_acquisition_rolls_back_reached_writes_expiry_and_exact_transaction_bounds() {
    recovery_fixture();
}

pub(crate) fn unknown_fixture() {
    recovery_fixture();
}

pub(crate) fn proposal_fixture() {
    recovery_fixture();
}
