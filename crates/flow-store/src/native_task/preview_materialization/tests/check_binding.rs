use super::*;
use flow_model::{
    check::{CONTRACT_KIND, CheckContract, Predicate},
    protected_admission::StableKey,
};

#[test]
fn retained_check_cannot_hide_changed_pins_or_unrelated_graph_rows() {
    let scratch = Scratch::new("preview-materialization-check-binding");
    let path = scratch.path().join("native");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let plan = plan();
    store.submit_preview_materialization(&plan).unwrap();
    let worker = store.register_worker("producer").unwrap();
    let producer = store
        .claim(&plan.invocation.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    let cas = storage(&scratch);
    let artifact = cas
        .install(&b"approved"[..], MAX_ARTIFACT_BYTES, deadline())
        .unwrap();
    let bundle = plan.bundle(artifact).unwrap();
    let completion = Completion {
        fence: producer.fence,
        commit: "producer-commit".into(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    let receipt = store
        .complete_local_materializations(&completion, &bundle, &cas, MAX_ARTIFACT_BYTES, deadline())
        .unwrap();
    let subject = store
        .materializations(&completion.commit)
        .unwrap()
        .pop()
        .unwrap();
    let check = LocalTextCheck {
        evaluation_commit: StableKey::new("evaluation-commit").unwrap(),
        subject_commit: StableKey::new(&completion.commit).unwrap(),
        subject: subject.check_subject(),
        definition: CheckContract {
            kind: CONTRACT_KIND.into(),
            revision: "local-artifact-utf8-v1".into(),
            subjects: vec!["payload".into()],
            predicate: Predicate::ValueEquals {
                subject: "payload".into(),
                expected: json!({"tag":"text","value":"approved"}),
            },
        },
        report_output: PreviewMaterialization::new("report", &blob_digest(b"report"), SIBLING)
            .unwrap()
            .slots[0]
            .clone(),
    };
    let binding = store
        .admit_preview_local_text_check(&receipt, ASSET, &check)
        .unwrap();
    let id = &binding.evaluation.id;
    // The existing generic validator also fails closed on the new envelope;
    // a format-79 reader without the route guard cannot claim this row.
    assert!(matches!(
        coverage::validate_pin(&store.conn, &binding.evaluation, NAMESPACE),
        Err(CommandError::Format)
    ));

    let read = || store.read_preview_local_text_check(ASSET);
    let raw = coverage::read_contract(&store.conn, id).unwrap().unwrap();
    let altered = raw.replacen(&completion.outcome, &blob_digest(b"wrong receipt"), 1);
    let set_pin = |pin: &str| {
        store
            .conn
            .execute(
                "UPDATE invocation SET required_outputs = ?2 WHERE run = ?1",
                params![id.run, pin],
            )
            .unwrap();
    };
    for pin in [altered, binding.contract.canonical_json()] {
        set_pin(&pin);
        assert!(matches!(read(), Err(CommandError::Format)));
        assert!(matches!(
            store.inspect_preview_materialization(ASSET),
            Err(CommandError::Format)
        ));
        assert!(matches!(
            store.preview_materialization_restore_target(ASSET),
            Err(CommandError::Format)
        ));
    }
    set_pin(&raw);
    assert_eq!(read().unwrap().unwrap().producer, receipt);

    store.conn.execute(
        "INSERT INTO invocation (run, revision, task, definition, inputs, output_contract, retry_safe)
         VALUES ('unrelated', 'revision', 'task', ?1, ?1, ?1, 0)",
        [blob_digest(b"unrelated row")],
    ).unwrap();
    assert!(matches!(
        read(),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(store.inspect_preview_materialization(ASSET).is_err());
    assert!(store.preview_materialization_restore_target(ASSET).is_err());
}
