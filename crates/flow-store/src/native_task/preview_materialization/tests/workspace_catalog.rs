//! Workspace catalog read of the retained dependent scalar materialization chain.
use super::*;
use flow_model::result_bundle::ReturnValue;

#[test]
fn workspace_catalog_labels_the_dependent_chain_and_binds_its_data_hops() {
    let scratch = Scratch::new("preview-materialization-workspace-catalog");
    let path = scratch.path().join("native");
    let cas = storage(&scratch);
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let producer = plan();
    let chain = DependentScalarPlan::new(
        &producer,
        "first",
        "second",
        &BTreeMap::from([("value".into(), "first".into())]),
        &BTreeMap::from([("amount".into(), "second".into())]),
    )
    .unwrap();
    store
        .submit_preview_dependent_scalar_materialization_dag(&producer, chain)
        .unwrap();
    let worker = store.register_worker("worker").unwrap();
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    let claim = store
        .claim(&producer.follower("first").id, &worker, 60_000)
        .unwrap()
        .unwrap();
    complete_scalar(&mut store, claim, "first-receipt", ReturnValue::Bool(false));
    let claim = store
        .claim(&producer.follower("second").id, &worker, 60_000)
        .unwrap()
        .unwrap();
    complete_scalar(
        &mut store,
        claim,
        "second-receipt",
        ReturnValue::Integer(31),
    );

    // Before the producer is accepted there is no materialization, and the
    // retained chain binds no edge to an unaccepted consumer.
    let early = reader.read_workspace_catalog_source().unwrap();
    assert_eq!(early.data_bindings, "materialization_dag");
    assert!(early.partitions.is_empty() && early.edges.is_empty());

    let admission = store
        .claim(&producer.invocation.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    let reference = cas
        .install(&b"totals"[..], MAX_ARTIFACT_BYTES, deadline())
        .unwrap();
    let bundle = producer.bundle(reference).unwrap();
    let produced = Completion {
        fence: admission.fence,
        commit: "producer-receipt".into(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    store
        .complete_local_materializations(&produced, &bundle, &cas, MAX_ARTIFACT_BYTES, deadline())
        .unwrap();

    let source = reader.read_workspace_catalog_source().unwrap();
    let [row] = source.partitions.as_slice() else {
        panic!("one accepted materialization: {:?}", source.partitions)
    };
    let report = reader.inspect_preview_materialization(ASSET).unwrap();
    let selected = report.materialization.unwrap();
    assert_eq!(row.asset.as_deref(), Some(ASSET));
    assert_eq!(row.partition, None);
    assert_eq!(
        (row.materialization.as_str(), row.commit.as_str()),
        (selected.id.as_str(), "producer-receipt")
    );
    assert_eq!(row.producer.task, "producer");
    let hops = source
        .edges
        .iter()
        .map(|e| {
            (
                e.consumer.task.as_str(),
                e.input.as_deref().unwrap(),
                e.upstream.task.as_str(),
                e.upstream_commit.as_str(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        hops,
        [
            ("producer", "amount", "second", "second-receipt"),
            ("second", "value", "first", "first-receipt"),
        ]
    );

    // A crossed retained chain is not reinterpreted as an unlabelled export.
    drop(store);
    let writer = rusqlite::Connection::open(&path).unwrap();
    let raw: String = writer
        .query_row("SELECT plan FROM preview_materialization_dag", [], |row| {
            row.get(0)
        })
        .unwrap();
    writer
        .execute(
            "UPDATE preview_materialization_dag SET plan = ?1",
            [raw.replace("\"amount\":\"second\"", "\"amount\":\"first\"")],
        )
        .unwrap();
    assert!(reader.read_workspace_catalog_source().is_err());
}

#[test]
fn workspace_catalog_keeps_the_authored_key_of_a_single_output() {
    let scratch = Scratch::new("preview-materialization-workspace-key");
    let path = scratch.path().join("native");
    let cas = storage(&scratch);
    let plan = plan();
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    store.submit_preview_materialization(&plan).unwrap();
    // The key is immutable and the extended schema still restores.
    assert!(
        store
            .conn
            .execute("UPDATE preview_materialization_key SET asset = 'x:y'", [])
            .is_err()
    );
    assert!(
        store
            .conn
            .execute("DELETE FROM preview_materialization_key", [])
            .is_err()
    );
    super::super::super::restore::validate_schema(&store.conn).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let admission = store
        .claim(&plan.invocation.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    let reference = cas
        .install(b"rows".as_slice(), MAX_ARTIFACT_BYTES, deadline())
        .unwrap();
    let bundle = plan.bundle(reference).unwrap();
    let completion = Completion {
        fence: admission.fence,
        commit: "single-receipt".into(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    store
        .complete_local_materializations(&completion, &bundle, &cas, MAX_ARTIFACT_BYTES, deadline())
        .unwrap();
    let source = SqliteTaskStore::open_read_only(&path)
        .unwrap()
        .read_workspace_catalog_source()
        .unwrap();
    let [row] = source.partitions.as_slice() else {
        panic!("one accepted materialization: {:?}", source.partitions)
    };
    assert_eq!(row.asset.as_deref(), Some(ASSET));
    assert_eq!(row.commit, "single-receipt");
}
