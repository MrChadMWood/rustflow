use super::*;
use flow_model::{
    check::Verdict,
    result_bundle::{CheckSlot, ReturnValue},
};

#[test]
fn r32_s08_ordinary_prerequisite_requires_an_exact_version_pass() {
    let scratch = Scratch::new("native-exact-check-prerequisite");
    let path = scratch.path().join("tasks");
    let cas = LocalArtifacts::initialize(scratch.path(), WS).unwrap();
    let mut store = SqliteTaskStore::initialize(&path, WS).unwrap();
    let mut peer = SqliteTaskStore::open(&path).unwrap();
    let producer = store.register_worker("producer").unwrap();
    let consumer = peer.register_worker("consumer").unwrap();
    let deadline = || Instant::now() + Duration::from_secs(10);
    let artifact = cas.install(&b"same bytes"[..], 32, deadline()).unwrap();

    let slot = |key: char, asset: &str| EmptyOutputSlot {
        coordinate: format!("asset_coordinate:sha256:{}", key.to_string().repeat(64)),
        binding: format!("asset_binding:sha256:{}", key.to_string().repeat(64)),
        asset: asset.into(),
    };
    let subject_slot = slot('a', "orders");
    let report_slot = slot('b', "quality-report");
    let outputs =
        |slot: &EmptyOutputSlot| MaterializedOutputContract::new(vec![slot.clone()]).unwrap();
    let invocation = |task: &str, output_contract| Invocation {
        id: InvocationId {
            run: "run".into(),
            revision: "rev".into(),
            task: task.into(),
        },
        definition: blob_digest(b"definition"),
        inputs: blob_digest(b"inputs"),
        output_contract,
        loss_policy: LossPolicy::Hold,
    };
    let accept_batch =
        |store: &mut SqliteTaskStore, inv: &Invocation, slot: &EmptyOutputSlot, checks| {
            let fence = store
                .claim(&inv.id, &producer, 60_000)
                .unwrap()
                .unwrap()
                .fence;
            let bundle = ResultBundle::new(
                WS,
                ProposedOutcome::Succeeded {
                    returned: None,
                    outputs: vec![OutputEvidence {
                        coordinate: slot.coordinate.clone(),
                        binding: slot.binding.clone(),
                        coverage: Coverage::Materialized(artifact.clone()),
                    }],
                    checks,
                },
            )
            .unwrap();
            let completion = Completion {
                fence,
                commit: format!("{}-commit", inv.id.task),
                status: OutcomeStatus::Succeeded,
                outcome: bundle.outcome_digest(),
            };
            store
                .complete_local_materializations(&completion, &bundle, &cas, 32, deadline())
                .unwrap();
            completion
        };
    let materialize = |store: &mut SqliteTaskStore, task| {
        let contract = outputs(&subject_slot);
        let inv = invocation(task, contract.digest());
        store.submit_materialized_outputs(&inv, &contract).unwrap();
        let completion = accept_batch(store, &inv, &subject_slot, vec![]);
        let subject = store.materializations(&completion.commit).unwrap()[0].check_subject();
        CheckSlot {
            contract: format!("contract:{}", blob_digest(b"required-check")),
            subject_commit: completion.commit,
            subject,
        }
    };
    let evaluate = |store: &mut SqliteTaskStore, task, required: &CheckSlot, verdict| {
        let pin =
            CheckedOutputContract::new(outputs(&report_slot), vec![required.clone()]).unwrap();
        let inv = invocation(task, pin.digest());
        store.submit_checked_outputs(&inv, &pin).unwrap();
        accept_batch(
            store,
            &inv,
            &report_slot,
            vec![ProposedCheck {
                contract: required.contract.clone(),
                subject: required.subject.clone(),
                verdict,
            }],
        )
    };
    let ordinary = |task| invocation(task, blob_digest(b"ordinary-output"));
    let ready = |store: &SqliteTaskStore, inv: &Invocation| {
        store.ready(None, 32).unwrap().ready.contains(&inv.id)
    };
    let finish = |peer: &mut SqliteTaskStore, fence: Fence| {
        let bundle = ResultBundle::new(
            WS,
            ProposedOutcome::Succeeded {
                returned: Some(ReturnValue::Bool(false)),
                outputs: vec![],
                checks: vec![],
            },
        )
        .unwrap();
        peer.complete_bundle(
            &Completion {
                commit: format!("{}-commit", fence.invocation.task),
                fence,
                status: OutcomeStatus::Succeeded,
                outcome: bundle.outcome_digest(),
            },
            &bundle,
        )
        .unwrap();
    };
    let run_checked = |peer: &mut SqliteTaskStore, inv: &Invocation, eval: &Completion| {
        assert!(ready(peer, inv));
        let admission = peer.claim(&inv.id, &consumer, 60_000).unwrap().unwrap();
        assert_ne!(admission.invocation.inputs, inv.inputs);
        assert_eq!(
            admission.predecessors,
            [PredecessorEvidence {
                task: eval.fence.invocation.task.clone(),
                commit: eval.commit.clone(),
                outcome: eval.outcome.clone(),
            }]
        );
        finish(peer, admission.fence);
    };

    let v1 = materialize(&mut store, "orders-v1");
    let old_pass = evaluate(&mut store, "evaluate-v1", &v1, Verdict::Pass);
    let first = ordinary("downstream-v1");
    assert!(
        store
            .submit_after_exact_check(&first, &v1, &old_pass.commit)
            .unwrap()
    );
    run_checked(&mut peer, &first, &old_pass);

    // Same asset, coordinate, binding and bytes; a new accepted materialization.
    let v2 = materialize(&mut store, "orders-v2");
    assert_ne!(v1.subject, v2.subject);
    let second = ordinary("downstream-v2");
    let assert_blocked = |peer: &mut SqliteTaskStore| {
        assert!(!ready(peer, &second));
        assert!(peer.claim(&second.id, &consumer, 60_000).unwrap().is_none());
    };
    assert!(
        !store
            .submit_after_exact_check(&second, &v2, "missing-v2-evaluation")
            .unwrap()
    );
    assert!(
        !store
            .submit_after_exact_check(&second, &v2, &old_pass.commit)
            .unwrap()
    );
    let mixed = CheckSlot {
        subject_commit: v2.subject_commit.clone(),
        ..v1.clone()
    };
    assert!(
        !store
            .submit_after_exact_check(&second, &mixed, &old_pass.commit)
            .unwrap()
    );
    assert_blocked(&mut peer);

    let failed = evaluate(&mut store, "evaluate-v2-fail", &v2, Verdict::Fail);
    assert_eq!(
        peer.lookup(&failed.commit).unwrap().unwrap().completion,
        failed
    );
    assert!(
        !store
            .submit_after_exact_check(&second, &v2, &failed.commit)
            .unwrap()
    );
    assert_blocked(&mut peer);

    let independent = ordinary("independent");
    store.submit(&independent).unwrap();
    assert!(ready(&peer, &independent));
    let work = peer
        .claim(&independent.id, &consumer, 60_000)
        .unwrap()
        .unwrap();
    assert!(work.predecessors.is_empty());
    finish(&mut peer, work.fence);
    assert_blocked(&mut peer);

    let pass = evaluate(&mut store, "evaluate-v2-pass", &v2, Verdict::Pass);
    let wrong_contract = CheckSlot {
        contract: format!("contract:{}", blob_digest(b"other-check")),
        ..v2.clone()
    };
    assert!(
        !store
            .submit_after_exact_check(&second, &wrong_contract, &pass.commit)
            .unwrap()
    );
    assert_blocked(&mut peer);
    assert!(
        store
            .submit_after_exact_check(&second, &v2, &pass.commit)
            .unwrap()
    );
    drop(store);
    let mut store = SqliteTaskStore::open(&path).unwrap();
    assert!(
        store
            .submit_after_exact_check(&second, &v2, &pass.commit)
            .unwrap()
    );
    assert!(matches!(
        store.submit_after_exact_check(&second, &v1, &old_pass.commit),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    run_checked(&mut peer, &second, &pass);
}
