use super::*;
use crate::native_task::{CatalogExactCheckSelection, CatalogVersionCheckEvidence};
use flow_model::{
    check::Verdict,
    result_bundle::{CheckSlot, ReturnValue},
};
use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
use std::{fs, sync::mpsc, thread};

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
    let prepare_batch =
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
            (completion, bundle)
        };
    let accept = |store: &mut SqliteTaskStore, (completion, bundle): (Completion, ResultBundle)| {
        store
            .complete_local_materializations(&completion, &bundle, &cas, 32, deadline())
            .unwrap();
        completion
    };
    let materialize = |store: &mut SqliteTaskStore, task| {
        let contract = outputs(&subject_slot);
        let inv = invocation(task, contract.digest());
        store.submit_materialized_outputs(&inv, &contract).unwrap();
        let prepared = prepare_batch(store, &inv, &subject_slot, vec![]);
        let completion = accept(store, prepared);
        let subject = store.materializations(&completion.commit).unwrap()[0].check_subject();
        CheckSlot {
            contract: format!("contract:{}", blob_digest(b"required-check")),
            subject_commit: completion.commit,
            subject,
        }
    };
    let prepare_evaluation = |store: &mut SqliteTaskStore, task, required: &CheckSlot, verdict| {
        let pin =
            CheckedOutputContract::new(outputs(&report_slot), vec![required.clone()]).unwrap();
        let inv = invocation(task, pin.digest());
        store.submit_checked_outputs(&inv, &pin).unwrap();
        prepare_batch(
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
    let evaluate = |store: &mut SqliteTaskStore, task, required: &CheckSlot, verdict| {
        let prepared = prepare_evaluation(store, task, required, verdict);
        accept(store, prepared)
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

    let (pass, bundle) = prepare_evaluation(&mut store, "evaluate-v2-pass", &v2, Verdict::Pass);
    assert_catalog_cut_does_not_observe_later_acceptance(
        &path, &mut store, &cas, &v2, &pass, &bundle,
    );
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

    // No artifact storage is available to the projection after the engine work.
    drop(cas);
    fs::remove_dir_all(scratch.path().join(WS)).unwrap();
    assert_catalog_exact_versions(&path, &store, &v1, &v2, &old_pass, &failed);
}

fn selection(slot: &CheckSlot, evaluation_commit: &str) -> CatalogExactCheckSelection {
    CatalogExactCheckSelection {
        subject_commit: slot.subject_commit.clone(),
        materialization_id: slot.subject.materialization_id.clone(),
        evaluation_commit: evaluation_commit.into(),
    }
}

fn assert_catalog_cut_does_not_observe_later_acceptance(
    path: &Path,
    writer: &mut SqliteTaskStore,
    cas: &LocalArtifacts,
    subject: &CheckSlot,
    evaluation: &Completion,
    bundle: &ResultBundle,
) {
    let reader = SqliteTaskStore::open_read_only(path).unwrap();
    let id = &evaluation.fence.invocation;
    let selected = selection(subject, &evaluation.commit);
    let export = || {
        reader.read_catalog_export_with_exact_check(
            &id.run,
            &[],
            &[],
            std::slice::from_ref(id),
            &selected,
        )
    };
    let receipt = thread::scope(|scope| {
        let (start, writing) = mpsc::channel();
        let (finished, committed) = mpsc::channel();
        let writer = scope.spawn(move || {
            writing.recv().ok()?;
            let receipt = writer
                .complete_local_materializations(
                    evaluation,
                    bundle,
                    cas,
                    32,
                    Instant::now() + Duration::from_secs(10),
                )
                .unwrap();
            finished.send(()).unwrap();
            Some(receipt)
        });
        let mut start = Some(start);
        // The run and invocation reads don't access the bundle column. Commit
        // on a separate connection just as this export first prepares to read
        // the retained bundle, after the actual export path has pinned its cut.
        reader
            .conn
            .authorizer(Some(move |context: AuthContext<'_>| {
                if matches!(
                    context.action,
                    AuthAction::Read {
                        table_name: "accepted",
                        column_name: "bundle",
                    }
                ) && let Some(start) = start.take()
                    && (start.send(()).is_err()
                        || committed.recv_timeout(Duration::from_secs(10)).is_err())
                {
                    return Authorization::Deny;
                }
                Authorization::Allow
            }))
            .unwrap();
        let result = export();
        reader
            .conn
            .authorizer(None::<fn(AuthContext<'_>) -> Authorization>)
            .unwrap();
        let receipt = writer.join().unwrap().expect("writer committed in the cut");
        let (cut, points, version) = result.unwrap();
        assert!(
            cut.tasks
                .iter()
                .all(|task| task.receipt.completion.commit != evaluation.commit)
        );
        let point = points[0].as_ref().unwrap();
        assert_eq!(point.captured_at, cut.captured_at);
        assert!(point.accepted.is_none());
        let (materialization, checked) = version.unwrap();
        assert_eq!(materialization.check_subject(), subject.subject);
        assert!(checked.is_none(), "late evaluation leaked into the cut");
        receipt
    });
    let (next, points, version) = export().unwrap();
    let (materialization, checked) = version.unwrap();
    let (accepted, checks) = checked.unwrap();
    assert_eq!(materialization.check_subject(), subject.subject);
    assert_eq!(accepted, receipt);
    assert_eq!(checks[0].verdict, Verdict::Pass);
    assert_eq!(
        points[0].as_ref().unwrap().accepted.as_ref(),
        Some(&receipt)
    );
    assert!(next.tasks.iter().any(|task| task.receipt == receipt));
}

fn assert_catalog_exact_versions(
    path: &Path,
    writer: &SqliteTaskStore,
    old: &CheckSlot,
    new: &CheckSlot,
    old_evaluation: &Completion,
    failed_evaluation: &Completion,
) {
    let reader = SqliteTaskStore::open_read_only(path).unwrap();
    let run = &old_evaluation.fence.invocation.run;
    let query =
        |check: &CatalogExactCheckSelection| -> Result<Option<CatalogVersionCheckEvidence>> {
            reader
                .read_catalog_export_with_exact_check(run, &[], &[], &[], check)
                .map(|(_, _, check)| check)
        };
    let wal = path.with_file_name("tasks-wal");
    let bytes = || (fs::read(path).unwrap(), fs::read(&wal).unwrap());
    let before = bytes();
    let original = selection(old, &old_evaluation.commit);
    let (materialization, checked) = query(&original).unwrap().unwrap();
    let (accepted, checks) = checked.unwrap();
    assert_eq!(&accepted.completion, old_evaluation);
    assert_eq!(materialization.commit, old.subject_commit);
    assert_eq!(materialization.check_subject(), old.subject);
    assert_eq!(
        checks,
        [ProposedCheck {
            contract: old.contract.clone(),
            subject: old.subject.clone(),
            verdict: Verdict::Pass,
        }]
    );
    let (new_materialization, not_applicable) = query(&selection(new, &old_evaluation.commit))
        .unwrap()
        .unwrap();
    assert_eq!(new_materialization.artifact, materialization.artifact);
    assert_eq!(new_materialization.check_subject(), new.subject);
    assert_eq!(not_applicable, Some((accepted, Vec::new())));
    let (_, new_failed) = query(&selection(new, &failed_evaluation.commit))
        .unwrap()
        .unwrap();
    let (failed, checks) = new_failed.unwrap();
    assert_eq!(&failed.completion, failed_evaluation);
    assert_eq!(checks[0].verdict, Verdict::Fail);
    assert_eq!(checks[0].subject, new.subject);
    assert!(
        query(&selection(old, "missing"))
            .unwrap()
            .unwrap()
            .1
            .is_none()
    );
    assert!(
        query(&CatalogExactCheckSelection {
            subject_commit: new.subject_commit.clone(),
            ..original.clone()
        })
        .unwrap()
        .is_none()
    );
    assert!(
        query(&CatalogExactCheckSelection {
            subject_commit: "missing".into(),
            ..original.clone()
        })
        .unwrap()
        .is_none()
    );
    for invalid in [
        CatalogExactCheckSelection {
            subject_commit: "".into(),
            ..original.clone()
        },
        CatalogExactCheckSelection {
            materialization_id: "orders".into(),
            ..original.clone()
        },
        CatalogExactCheckSelection {
            evaluation_commit: "eval/old".into(),
            ..original.clone()
        },
    ] {
        assert!(matches!(
            query(&invalid),
            Err(CommandError::Rejected(Rejection::Invalid))
        ));
    }
    assert!(matches!(
        writer.read_catalog_export_with_exact_check(run, &[], &[], &[], &original),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    assert_eq!(
        bytes(),
        before,
        "read modified native database or WAL bytes"
    );

    let accepted_bytes = |commit: &str| -> Vec<u8> {
        writer
            .conn
            .query_row(
                "SELECT bundle FROM accepted WHERE commit_id = ?1",
                [commit],
                |row| row.get(0),
            )
            .unwrap()
    };
    let replace_bytes = |commit: &str, bundle: &[u8]| {
        assert_eq!(
            writer
                .conn
                .execute(
                    "UPDATE accepted SET bundle = ?1 WHERE commit_id = ?2",
                    params![bundle, commit],
                )
                .unwrap(),
            1
        );
    };
    // Bytes from an authentic different evaluation cannot replace the old
    // accepted bundle. Missing *required* evidence is not an empty verdict.
    let bytes_v1 = accepted_bytes(&old_evaluation.commit);
    replace_bytes(
        &old_evaluation.commit,
        &accepted_bytes(&failed_evaluation.commit),
    );
    assert!(matches!(query(&original), Err(CommandError::Format)));
    replace_bytes(&old_evaluation.commit, &bytes_v1);
    assert!(query(&original).unwrap().is_some());
    writer
        .conn
        .execute(
            "UPDATE accepted SET bundle = NULL, bundled = 0 WHERE commit_id = ?1",
            [&old_evaluation.commit],
        )
        .unwrap();
    assert!(matches!(query(&original), Err(CommandError::Format)));
    assert!(matches!(
        reader.read_exact_version_check(&original),
        Err(CommandError::Format)
    ));
}
