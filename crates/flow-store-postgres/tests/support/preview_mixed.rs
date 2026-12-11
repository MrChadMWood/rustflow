use super::*;
use flow_model::{
    native_hold::{HeldResolutionAction, HeldResolutionRequest},
    protected_admission::StableKey,
};
use serde_json::json;

const SIBLING: &str = "warehouse:daily/skipped";
const MIXED: &str = "RUSTFLOW_TEST_POSTGRES_PREVIEW_MIXED";
const MIXED_LOST: &str = "RUSTFLOW_TEST_POSTGRES_PREVIEW_MIXED_LOST";
const MIXED_FAILED: &str = "RUSTFLOW_TEST_POSTGRES_PREVIEW_MIXED_FAILED";

fn mixed_plan(empty: &str) -> PreviewMaterialization {
    PreviewMaterialization::new_mixed(
        "snapshot",
        &plan().invocation.id.revision,
        &[ASSET.into(), SIBLING.into()],
        empty,
    )
    .unwrap()
}

fn reference() -> ArtifactRef {
    ArtifactRef::local(NAMESPACE, &blob_digest(BYTES), BYTES.len() as u64).unwrap()
}

fn request(fence: Fence, bundle: &ResultBundle) -> Completion {
    Completion {
        fence,
        commit: "fixture-mixed".into(),
        status: bundle.status(),
        outcome: bundle.outcome_digest(),
    }
}

fn assert_no_coverage(client: &mut Client, status: &str) {
    for asset in [ASSET, SIBLING] {
        let report = PostgresTasks::inspect_preview_materialization(client, asset).unwrap();
        assert_eq!(report.status, status);
        assert!(report.mixed_outputs.is_none());
        assert!(report.completed_empty.is_none());
        assert!(report.materialization.is_none());
        assert!(report.materializations.is_none());
    }
}

#[test]
#[ignore = "requires a dedicated fresh disposable PostgreSQL 16+ database"]
fn preview_mixed_uses_exact_pin_and_atomic_acceptance() {
    let plan = mixed_plan(SIBLING);
    let id = &plan.invocation.id;
    let mut admin = connect(MIXED);
    assert!(matches!(
        PostgresTasks::initialize_preview_materialization_dag(
            connect(MIXED),
            &plan,
            &[("follow".into(), vec![id.task.clone()])],
        ),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    let mut store =
        PostgresTasks::initialize_preview_materialization(connect(MIXED), &plan).unwrap();
    let d = store.deployment().clone();
    assert!(matches!(
        PostgresTasks::attach(connect(MIXED), d.clone()),
        Err(Error::UnsupportedFormat)
    ));
    assert!(matches!(
        PostgresTasks::stage_restore(&mut admin, &d),
        Err(Error::UnsupportedFormat)
    ));
    assert!(matches!(
        PostgresTasks::validate_restore(&mut admin, &d),
        Err(Error::UnsupportedFormat)
    ));
    assert!(matches!(
        PostgresTasks::activate_restore(
            &mut admin,
            &d,
            &Deployment {
                incarnation: "fixture-restored".into(),
                ..d.clone()
            }
        ),
        Err(Error::UnsupportedFormat)
    ));
    assert!(matches!(
        store.cancel(id),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert_no_coverage(&mut admin, "pending");

    let raw: String = admin
        .query_one(
            "SELECT plan FROM flow_native_v1.preview_materialization_v1",
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(
        raw,
        format!(r#"{{"declared_assets":["{SIBLING}","{ASSET}"],"empty_asset":"{SIBLING}"}}"#)
    );
    let set_pin = |admin: &mut Client, raw: &str| {
        admin
            .execute(
                "UPDATE flow_native_v1.preview_materialization_v1 SET plan = $1",
                &[&raw],
            )
            .unwrap();
    };
    let worker = store.register_worker("fixture-pin-check").unwrap();
    let noncanonical = format!(" {raw}");
    for bad in [
        &noncanonical,
        &raw.replace(
            &format!(r#""empty_asset":"{SIBLING}""#),
            &format!(r#""empty_asset":"{ASSET}""#),
        ),
    ] {
        set_pin(&mut admin, bad);
        assert!(matches!(
            store.claim_preview_materialization(id, &worker, 60_000),
            Err(Error::Invariant)
        ));
        assert!(matches!(
            PostgresTasks::inspect_preview_materialization(&mut admin, ASSET),
            Err(Error::Invariant)
        ));
    }
    set_pin(&mut admin, &raw);

    let bundle = plan.mixed_bundle(reference()).unwrap();
    let completion = request(claim(&mut store, &plan), &bundle);
    let scratch = Scratch::new();
    let cas = LocalArtifacts::initialize(&scratch.0, NAMESPACE).unwrap();
    let publish = |s: &mut PostgresTasks, candidate: &ResultBundle| {
        s.complete_preview_mixed(
            &request(completion.fence.clone(), candidate),
            candidate,
            &cas,
            MAX_ARTIFACT_BYTES,
            deadline(),
        )
    };
    let swapped = mixed_plan(ASSET).mixed_bundle(reference()).unwrap();
    let artifact_variant = |reference| {
        let mut outputs = bundle.mixed_outputs().unwrap().to_vec();
        for output in &mut outputs {
            if matches!(output.coverage, Coverage::Materialized(_)) {
                output.coverage = Coverage::Materialized(reference);
                break;
            }
        }
        ResultBundle::new(
            NAMESPACE,
            ProposedOutcome::Succeeded {
                returned: None,
                outputs,
                checks: vec![],
            },
        )
        .unwrap()
    };
    let oversized = artifact_variant(
        ArtifactRef::local(NAMESPACE, &blob_digest(BYTES), MAX_ARTIFACT_BYTES + 1).unwrap(),
    );
    let shared = artifact_variant(
        ArtifactRef::s3(
            NAMESPACE,
            &blob_digest(BYTES),
            BYTES.len() as u64,
            "fixture-bucket",
            "fixture-version",
        )
        .unwrap(),
    );
    let empty = empty_plan().completed_empty_bundle().unwrap();
    let all = super::plan().bundle(reference()).unwrap();
    let inline = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Null),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    assert!(matches!(
        publish(&mut store, &swapped),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    for wrong in [&all, &empty, &inline, &oversized, &shared] {
        assert!(matches!(
            publish(&mut store, wrong),
            Err(Error::Rejected(Rejection::Invalid))
        ));
    }
    assert!(matches!(
        store.complete(&completion),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        store.complete_empty_outputs(&request(completion.fence.clone(), &empty), &empty),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        store.complete_bundle(&request(completion.fence.clone(), &inline), &inline),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        store.complete_local_materializations(
            &request(completion.fence.clone(), &all),
            &all,
            &cas,
            MAX_ARTIFACT_BYTES,
            deadline()
        ),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        publish(&mut store, &bundle),
        Err(Error::Artifact(flow_model::Error("ARTIFACT_UNAVAILABLE")))
    ));

    let object = scratch
        .0
        .join(NAMESPACE)
        .join(reference().local_blob_name().unwrap());
    fs::write(&object, vec![0; BYTES.len()]).unwrap();
    fs::set_permissions(&object, Permissions::from_mode(0o400)).unwrap();
    assert!(matches!(
        publish(&mut store, &bundle),
        Err(Error::Artifact(flow_model::Error(
            "ARTIFACT_DIGEST_MISMATCH"
        )))
    ));
    fs::remove_file(&object).unwrap();
    assert_eq!(
        cas.install(BYTES, MAX_ARTIFACT_BYTES, deadline()).unwrap(),
        reference()
    );
    assert!(matches!(
        store.complete_preview_mixed(&completion, &bundle, &cas, 0, deadline()),
        Err(Error::Artifact(_))
    ));
    assert!(matches!(
        store.complete_preview_mixed(
            &completion,
            &bundle,
            &cas,
            MAX_ARTIFACT_BYTES,
            Instant::now()
        ),
        Err(Error::Artifact(_))
    ));
    assert_unpublished(&store, &completion);
    assert_no_coverage(&mut admin, "in_flight");

    arm_rollback(&mut admin);
    let rejected = publish(&mut store, &bundle);
    assert!(
        matches!(&rejected, Err(Error::Database(err)) if err.code() == Some(&SqlState::CHECK_VIOLATION)),
        "expected deferred rollback, got {rejected:?}"
    );
    assert_unpublished(&store, &completion);
    assert_no_coverage(&mut admin, "in_flight");
    assert!(
        admin
            .query_one(
                "SELECT NOT released FROM flow_native_v1.write_reservation",
                &[]
            )
            .unwrap()
            .get::<_, bool>(0)
    );
    disarm_rollback(&mut admin);

    let receipt = publish(&mut store, &bundle).unwrap();
    assert_eq!(receipt.completion, completion);
    assert_eq!(
        store.pending_outcomes(10).unwrap(),
        [completion.commit.as_str()]
    );
    let records = store.materializations(&completion.commit).unwrap();
    assert_eq!(records.len(), 1);
    let record = &records[0];
    assert_eq!(record.artifact, reference());
    assert!(
        admin
            .query_one("SELECT released FROM flow_native_v1.write_reservation", &[])
            .unwrap()
            .get::<_, bool>(0)
    );

    fs::remove_file(&object).unwrap();
    assert_eq!(
        store
            .complete_preview_mixed(&completion, &bundle, &cas, 0, Instant::now())
            .unwrap(),
        receipt
    );
    assert_eq!(
        store.lookup_bundle(&completion.commit).unwrap(),
        Some(bundle.clone())
    );
    assert!(matches!(
        store.complete(&completion),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        publish(&mut store, &swapped),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    set_pin(&mut admin, &noncanonical);
    assert!(matches!(
        store.complete_preview_mixed(&completion, &bundle, &cas, 0, Instant::now()),
        Err(Error::Invariant)
    ));
    assert!(matches!(
        store.lookup_bundle(&completion.commit),
        Err(Error::Invariant)
    ));
    set_pin(&mut admin, &raw);
    drop(store);

    let mut reader = connect(MIXED);
    for asset in [ASSET, SIBLING] {
        let report = PostgresTasks::inspect_preview_materialization(&mut reader, asset).unwrap();
        assert_eq!(report.status, "succeeded");
        if asset == ASSET {
            assert_eq!(
                PostgresTasks::preview_materialization_restore_target(&mut reader, asset).unwrap(),
                (
                    plan.invocation.id.task.clone(),
                    completion.commit.clone(),
                    reference()
                )
            );
        } else {
            assert_no_restore_target(&mut reader, asset);
        }
        assert!(report.materialization.is_none() && report.materializations.is_none());
        assert!(report.completed_empty.is_none() && report.selection.is_none());
        assert_eq!(
            serde_json::to_value(report.mixed_outputs.unwrap()).unwrap(),
            json!({
                "materialized": { (ASSET): {"id": record.id, "commit": completion.commit, "artifact": reference().to_value()} },
                "completed_empty": { (SIBLING): {"commit": completion.commit} }
            })
        );
    }
}

#[test]
#[ignore = "requires dedicated fresh disposable PostgreSQL 16+ databases"]
fn preview_mixed_failure_and_loss_retain_both_scopes() {
    for (database, failed) in [(MIXED_LOST, false), (MIXED_FAILED, true)] {
        let plan = mixed_plan(ASSET);
        let mut store =
            PostgresTasks::initialize_preview_materialization(connect(database), &plan).unwrap();
        let mut admin = connect(database);
        let bundle = plan.mixed_bundle(reference()).unwrap();
        let completion = request(claim(&mut store, &plan), &bundle);
        let fence = &completion.fence;
        if failed {
            let failure = Completion {
                commit: "fixture-failed".into(),
                status: OutcomeStatus::Failed,
                outcome: failed_outcome(),
                ..completion.clone()
            };
            assert_eq!(store.complete(&failure).unwrap().completion, failure);
            assert!(store.lookup_bundle(&failure.commit).unwrap().is_none());
            assert!(store.materializations(&failure.commit).unwrap().is_empty());
            assert_eq!(
                store.pending_outcomes(10).unwrap(),
                [failure.commit.as_str()]
            );
        } else {
            let wrong = Fence {
                attempt: "wrong-attempt".into(),
                ..fence.clone()
            };
            assert!(matches!(
                store.hold_preview_mixed(&wrong),
                Err(Error::Rejected(Rejection::Stale))
            ));
            assert!(matches!(
                store.hold_preview_completed_empty(fence),
                Err(Error::Rejected(Rejection::Conflict))
            ));
            assert_no_coverage(&mut admin, "in_flight");
            store.hold_preview_mixed(fence).unwrap();
            assert_unpublished(&store, &completion);
        }
        assert!(matches!(
            store.hold_preview_mixed(fence),
            Err(Error::Rejected(Rejection::Stale))
        ));
        let scratch = Scratch::new();
        let cas = LocalArtifacts::initialize(&scratch.0, NAMESPACE).unwrap();
        assert!(matches!(
            store.complete_preview_mixed(
                &completion,
                &bundle,
                &cas,
                MAX_ARTIFACT_BYTES,
                deadline()
            ),
            Err(Error::Rejected(Rejection::Stale))
        ));
        assert_no_coverage(&mut admin, if failed { "failed" } else { "held" });
        assert!(store.lookup(&completion.commit).unwrap().is_none());
        let hold = store.inspect_hold(&plan.invocation.id).unwrap().unwrap();
        assert_eq!(
            hold.writes,
            plan.mixed_contract().unwrap().writes(NAMESPACE).unwrap()
        );
        assert_eq!(hold.writes.scopes().len(), 2);
        assert!(matches!(
            store.record_held_resolution(&HeldResolutionRequest {
                authority: fence.deployment.clone(),
                hold,
                action: HeldResolutionAction::KeepHeld,
                actor: StableKey::new("fixture-operator").unwrap(),
                reason: StableKey::new("fixture-reason").unwrap(),
            }),
            Err(Error::Rejected(Rejection::Conflict))
        ));
        assert!(
            store
                .claim_preview_materialization(
                    &plan.invocation.id,
                    &fence.worker_incarnation,
                    60_000
                )
                .unwrap()
                .is_none()
        );
    }
}
