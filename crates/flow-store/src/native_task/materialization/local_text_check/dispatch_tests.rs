use super::*;
use crate::test_scratch::Scratch;
use std::fs::DirBuilder;
use std::os::unix::fs::DirBuilderExt;

const ASSET: &str = "warehouse:preview/orders";

fn preview(scratch: &Scratch) -> (SqliteTaskStore, LocalArtifacts, Receipt, LocalTextCheck) {
    let path = scratch.path().join("tasks");
    let root = scratch.path().join("cas");
    DirBuilder::new().mode(0o700).create(&root).unwrap();
    let ns = local_preview::NAMESPACE;
    let cas = LocalArtifacts::initialize(&root, ns).unwrap();
    let mut store = SqliteTaskStore::initialize(&path, ns).unwrap();
    let plan = preview_materialization::PreviewMaterialization::new(
        "producer",
        &blob_digest(b"revision"),
        ASSET,
    )
    .unwrap();
    store.submit_preview_materialization(&plan).unwrap();
    let worker = store.register_worker("producer").unwrap();
    let claim = store
        .claim(&plan.invocation.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    let artifact = cas
        .install(&b"verified but unexpected"[..], 64, deadline)
        .unwrap();
    let bundle = plan.bundle(artifact).unwrap();
    let receipt = store
        .complete_local_materializations(
            &Completion {
                fence: claim.fence,
                status: OutcomeStatus::Succeeded,
                commit: "prior".into(),
                outcome: bundle.outcome_digest(),
            },
            &bundle,
            &cas,
            64,
            deadline,
        )
        .unwrap();
    let subject = store.materializations("prior").unwrap().pop().unwrap();
    let check = LocalTextCheck {
        evaluation_commit: StableKey::new("evaluation").unwrap(),
        subject_commit: StableKey::new("prior").unwrap(),
        subject: subject.check_subject(),
        definition: CheckContract {
            kind: CONTRACT_KIND.into(),
            revision: REVISION.into(),
            subjects: vec!["payload".into()],
            predicate: Predicate::ValueEquals {
                subject: "payload".into(),
                expected: json!({"tag":"text","value":"expected"}),
            },
        },
        report_output: EmptyOutputSlot {
            coordinate: format!("asset_coordinate:{}", blob_digest(b"report")),
            binding: format!("asset_binding:{}", blob_digest(b"report")),
            asset: "quality-report".into(),
        },
    };
    store
        .admit_preview_local_text_check(&receipt, ASSET, &check)
        .unwrap();
    (store, cas, receipt, check)
}

#[test]
fn lost_or_cancelled_attempt_cannot_publish_or_be_replaced() {
    for cancel in [false, true] {
        let scratch = Scratch::new("preview-text-check-fenced");
        let (mut store, cas, producer, check) = preview(&scratch);
        let deadline = Instant::now() + Duration::from_secs(10);
        let binding = store
            .approved_preview_check(&producer, ASSET, &check)
            .unwrap();
        let prepared = check.prepare().unwrap();
        let verdict = evaluate_text(&binding.subject, prepared.text, &cas, deadline).unwrap();
        let authority = PreviewCheckAuthority {
            asset: ASSET,
            binding: &binding,
            verdict: verdict.clone(),
        };
        let worker = store.register_worker("evaluator").unwrap();
        let id = &binding.evaluation.id;
        let admission = store
            .claim_inner(
                id,
                &worker,
                60_000,
                None,
                None,
                protected::ClaimRoute::PreviewTextCheck(&authority),
            )
            .unwrap()
            .unwrap();
        assert_eq!(
            store
                .read_preview_local_text_check(ASSET)
                .unwrap()
                .unwrap()
                .state,
            PreviewTextCheckState::InFlight
        );
        let bundle = install_report(
            store.deployment(),
            &check.report_output,
            prepared.slot,
            verdict,
            &cas,
            deadline,
        )
        .unwrap();
        let completion = Completion {
            fence: admission.fence,
            commit: check.evaluation_commit.as_str().into(),
            status: OutcomeStatus::Succeeded,
            outcome: bundle.outcome_digest(),
        };
        assert!(matches!(
            store.complete_local_materializations(
                &completion,
                &bundle,
                &cas,
                MAX_REPORT_BYTES,
                deadline
            ),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        if cancel {
            assert_eq!(
                store
                    .cancel_preview_local_text_check(&producer, ASSET, &check)
                    .unwrap(),
                Cancellation::HeldForRecovery
            );
        } else {
            store
                .conn
                .execute(
                    "UPDATE attempt SET deadline = 1 WHERE id = ?1",
                    [&completion.fence.attempt],
                )
                .unwrap();
            assert_eq!(store.recover_expired(id).unwrap(), Recovery::Held);
        }
        drop(store);
        let mut store = SqliteTaskStore::open(&scratch.path().join("tasks")).unwrap();
        assert!(matches!(
            store.complete_with(
                &completion,
                Some(&bundle),
                None,
                None,
                &authority,
                None,
                None
            ),
            Err(CommandError::Rejected(Rejection::Stale))
        ));
        assert!(
            store
                .evaluate_preview_local_text_check(&producer, ASSET, &check, &cas, Instant::now())
                .unwrap()
                .is_none()
        );
        assert_eq!(
            store
                .read_preview_local_text_check(ASSET)
                .unwrap()
                .unwrap()
                .state,
            PreviewTextCheckState::Held
        );
        assert_eq!(store.pending_outcomes(8).unwrap(), ["prior"]);
        assert!(store.checks(&completion.commit).unwrap().is_empty());
        let incarnation = store.deployment().incarnation.clone();
        store.deactivate_local_preview(&incarnation).unwrap();
        let target = scratch.path().join("copy");
        SqliteTaskStore::copy_local_preview(
            &scratch.path().join("tasks"),
            &target,
            &incarnation,
            Some(&cas),
        )
        .unwrap();
        let copy = SqliteTaskStore::open_read_only(&target).unwrap();
        assert_eq!(
            copy.read_preview_local_text_check(ASSET)
                .unwrap()
                .unwrap()
                .state,
            PreviewTextCheckState::Held
        );
    }
}

#[test]
fn a_verified_text_mismatch_is_fail_and_missing_check_outbox_is_corruption() {
    let scratch = Scratch::new("preview-text-check-fail");
    let (mut store, cas, producer, check) = preview(&scratch);
    // The exact shape written before asset-selector retention remains
    // inspectable and can only gain its selector with the original approval.
    let mut prior = store.read_preview_local_text_check(ASSET).unwrap().unwrap();
    prior.retained_asset = None;
    store
        .conn
        .execute(
            "UPDATE invocation SET required_outputs = ?1 WHERE run = ?2",
            params![prior.retained_pin().unwrap(), PREVIEW_CHECK_RUN],
        )
        .unwrap();
    assert_eq!(
        store
            .read_preview_local_text_check(ASSET)
            .unwrap()
            .unwrap()
            .evaluation,
        prior.evaluation
    );
    let receipt = store
        .evaluate_preview_local_text_check(
            &producer,
            ASSET,
            &check,
            &cas,
            Instant::now() + Duration::from_secs(10),
        )
        .unwrap()
        .unwrap();
    assert_eq!(receipt.completion.fence.invocation, prior.evaluation.id);
    assert_eq!(
        store
            .read_preview_local_text_check(ASSET)
            .unwrap()
            .unwrap()
            .retained_asset
            .as_deref(),
        Some(ASSET)
    );
    assert_eq!(receipt.completion.status, OutcomeStatus::Succeeded);
    assert_eq!(
        store.checks(&receipt.completion.commit).unwrap()[0].verdict,
        Verdict::Fail
    );
    store
        .conn
        .execute(
            "DELETE FROM outcome_outbox WHERE commit_id = ?1",
            [&receipt.completion.commit],
        )
        .unwrap();
    assert!(matches!(
        store.inspect_preview_materialization(ASSET),
        Err(CommandError::Format)
    ));
    assert!(matches!(
        store.read_preview_local_text_check(ASSET),
        Err(CommandError::Format)
    ));
    assert!(matches!(
        store.preview_materialization_restore_target(ASSET),
        Err(CommandError::Format)
    ));
    assert!(matches!(
        store.checks(&receipt.completion.commit),
        Err(CommandError::Format)
    ));
}
