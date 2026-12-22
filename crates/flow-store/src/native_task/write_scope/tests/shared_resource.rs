use super::*;
use flow_model::result_bundle::{ProposedOutcome, ResultBundle, ReturnValue};

const WS: &str = "workspace:r128:00000000000000000000000000000001";

fn invocation(task: &str, run: &str) -> Invocation {
    Invocation {
        id: InvocationId {
            run: run.into(),
            revision: "v1".into(),
            task: task.into(),
        },
        definition: blob_digest(task.as_bytes()),
        inputs: blob_digest(b"fixture inputs"),
        output_contract: blob_digest(b"inline return; no assets"),
        loss_policy: LossPolicy::Hold,
    }
}

fn inline(value: ReturnValue) -> ResultBundle {
    ResultBundle::new(
        WS,
        ProposedOutcome::Succeeded {
            returned: Some(value),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap()
}

fn request(admission: &Admission, bundle: &ResultBundle) -> Completion {
    Completion {
        outcome: bundle.outcome_digest(),
        ..complete(admission, OutcomeStatus::Succeeded)
    }
}

#[test]
fn ordinary_compaction_and_ingestion_share_resource_admission() {
    let scratch = Scratch::new("shared-task-resource");
    let control = scratch.path().join("native.db");
    let target = scratch.path().join("warehouse.db");
    Connection::open(&target)
        .unwrap()
        .execute_batch(
            "CREATE TABLE events (id INTEGER PRIMARY KEY); INSERT INTO events VALUES (1)",
        )
        .unwrap();

    let mut maintainer = SqliteTaskStore::initialize(&control, WS).unwrap();
    let mut loader = SqliteTaskStore::open(&control).unwrap();
    let maintain = invocation("compact", "maintenance");
    let ingest = invocation("ingest", "ingestion");
    let maintenance_worker = maintainer.register_worker("maintenance").unwrap();
    let ingestion_worker = loader.register_worker("ingestion").unwrap();
    let writes = WriteSet::new(key(WS), &[WriteScope::Resource(key("warehouse"))]).unwrap();
    maintainer.submit_scoped(&maintain, &writes).unwrap();
    loader.submit_scoped(&ingest, &writes).unwrap();

    let maintenance = maintainer
        .claim(&maintain.id, &maintenance_worker, 60_000)
        .unwrap()
        .unwrap();
    let other = WriteSet::new(key(WS), &[WriteScope::Resource(key("elsewhere"))]).unwrap();
    assert!(matches!(
        loader.submit_scoped(&ingest, &other),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    loader.submit_scoped(&ingest, &writes).unwrap();
    assert!(
        loader
            .claim(&ingest.id, &ingestion_worker, 60_000)
            .unwrap()
            .is_none()
    );
    // Fixture task body, after claim and outside the native control transaction.
    Connection::open(&target)
        .unwrap()
        .execute_batch("VACUUM")
        .unwrap();
    assert!(
        loader
            .claim(&ingest.id, &ingestion_worker, 60_000)
            .unwrap()
            .is_none()
    );
    let bundle = inline(ReturnValue::Null);
    let completion = request(&maintenance, &bundle);
    let receipt = maintainer.complete_bundle(&completion, &bundle).unwrap();
    assert_eq!(receipt.completion, completion);

    // Only successful acceptance releases the exclusion. The first eligible
    // ingestion claim gets epoch one; neither refusal created an attempt.
    let ingestion = loader
        .claim(&ingest.id, &ingestion_worker, 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(ingestion.fence.epoch, 1);

    // Observe settlement through a separate connection after reopen. Exact
    // replay and a valid but different outcome must both leave storage unchanged.
    drop(maintainer);
    let mut reopened = SqliteTaskStore::open(&control).unwrap();
    let version = || {
        loader
            .conn
            .pragma_query_value(None, "data_version", |row| row.get::<_, i64>(0))
            .unwrap()
    };
    let before = version();
    assert_eq!(
        reopened.complete_bundle(&completion, &bundle).unwrap(),
        receipt
    );
    let changed = inline(ReturnValue::Bool(false));
    assert!(matches!(
        reopened.complete_bundle(&request(&maintenance, &changed), &changed),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let mut fresh_commit = completion.clone();
    fresh_commit.commit = "maintenance-again".into();
    assert!(matches!(
        reopened.complete_bundle(&fresh_commit, &bundle),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert_eq!(version(), before);
    assert_eq!(reopened.lookup(&completion.commit).unwrap(), Some(receipt));
    assert_eq!(
        reopened.lookup_bundle(&completion.commit).unwrap(),
        Some(bundle)
    );
    assert!(
        reopened
            .materializations(&completion.commit)
            .unwrap()
            .is_empty()
    );
    assert_eq!(reopened.pending_outcomes(10).unwrap(), ["maintenance"]);
    assert!(reopened.lookup("ingestion").unwrap().is_none());

    let db = Connection::open(&target).unwrap();
    let inserted = db.execute("INSERT INTO events VALUES (2)", []).unwrap();
    assert_eq!(inserted, 1);
    let bundle = inline(ReturnValue::Integer(i64::try_from(inserted).unwrap()));
    let completion = request(&ingestion, &bundle);
    let receipt = loader.complete_bundle(&completion, &bundle).unwrap();
    assert_eq!(receipt.completion, completion);
    assert_eq!(reopened.lookup(&completion.commit).unwrap(), Some(receipt));
    assert_eq!(
        reopened.pending_outcomes(10).unwrap(),
        ["ingestion", "maintenance"]
    );
    let count: i64 = db
        .query_row("SELECT count(*) FROM events", [], |row| row.get(0))
        .unwrap();
    assert_eq!(count, 2);
}
