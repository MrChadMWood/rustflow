use super::*;
use crate::native_task::{
    dispatch_gate::gate,
    sensor_held_reader::{SensorHeldPin, SensorPassPin, check_sensor_held_pin},
    trigger::sensor_fixture::version_check::ExactPass,
};
use flow_model::{
    check::Verdict,
    native_consumption::{GatedConsumptionCommands as Gate, ProtectedConsumptionCommands},
    native_dispatch_gate::DispatchGate,
    native_task::Cancellation,
    result_bundle::{CheckedOutputContract, NativeMaterialization, ProposedCheck},
};

pub(in crate::native_task::trigger) const PASS: &str = "original-pass";
pub(in crate::native_task::trigger) const OTHER_PASS: &str = "original-other-pass";
pub(super) const FAIL: &str = "original-fail";
pub(super) const WRONG_CONTRACT: &str = "original-pass-wrong-contract";
pub(super) const CORRECTED_PASS: &str = "corrected-pass";

pub(in crate::native_task::trigger) fn required_check(
    materialization: &NativeMaterialization,
) -> CheckSlot {
    CheckSlot {
        contract: format!("contract:{}", blob_digest(b"fixture orders quality check")),
        subject_commit: materialization.commit.clone(),
        subject: materialization.check_subject(),
    }
}

pub(super) fn attachments(store: &SqliteTaskStore) -> i64 {
    store
        .conn
        .query_row("SELECT count(*) FROM sensor_root_check", [], |row| {
            row.get(0)
        })
        .unwrap()
}

pub(in crate::native_task::trigger) fn prepare(
    store: &mut SqliteTaskStore,
    cas: &LocalArtifacts,
    id: &InvocationId,
    key: &str,
    load: Load<'_>,
    correction: &CaptureSelectionRequest<'_>,
) {
    let worker = store.register_worker("check-evaluator").unwrap();
    let original = store
        .plan_capture_inputs(&load.recipe.as_request())
        .unwrap();
    let corrected = store.plan_capture_inputs(correction).unwrap();
    let old = &original.batches()[0].batch.materializations[0];
    let new = &corrected.batches()[0].batch.materializations[0];
    assert_eq!(old.artifact, new.artifact);
    assert_ne!(old.check_subject(), new.check_subject());
    let original_slot = load.required_check.unwrap();
    assert_eq!(original_slot, &required_check(old));
    let corrected_slot = required_check(new);
    let wrong_contract = CheckSlot {
        contract: format!("contract:{}", blob_digest(b"some other quality check")),
        ..original_slot.clone()
    };
    let refuses = |store: &mut SqliteTaskStore, commit: Option<&str>| {
        assert!(matches!(
            load.admit_with_check(store, key, commit),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        assert_eq!(counts(store, id), (0, 0, 0, 0));
        assert_eq!(attachments(store), 0);
        assert!(store.ready_planned_gated(None, 1).unwrap().ready.is_empty());
        assert!(
            Gate::reserve_gated_consumption(
                store,
                id,
                &worker,
                60_000,
                load.admission,
                load.intent
            )
            .unwrap()
            .is_none()
        );
    };
    refuses(store, None);
    refuses(store, Some(PASS)); // no evaluation has yet accepted
    for (slot, commit, verdict) in [
        (original_slot, FAIL, Verdict::Fail),
        (&wrong_contract, WRONG_CONTRACT, Verdict::Pass),
        (&corrected_slot, CORRECTED_PASS, Verdict::Pass),
    ] {
        evaluate(store, cas, &worker, slot, commit, verdict);
        refuses(store, Some(commit));
    }

    evaluate(store, cas, &worker, original_slot, PASS, Verdict::Pass);
    evaluate(
        store,
        cas,
        &worker,
        original_slot,
        OTHER_PASS,
        Verdict::Pass,
    );
    // Even if an owner selected the corrected exact subject, an original
    // PASS would not apply. Evaluate that question without creating a root.
    let read = store.conn.unchecked_transaction().unwrap();
    assert!(matches!(
        ExactPass::verify(&read, store.deployment(), &corrected, &corrected_slot, PASS),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        ExactPass::verify(&read, store.deployment(), &corrected, original_slot, PASS),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    read.commit().unwrap();
    // Omitting the whole check policy cannot admit the checked request.
    assert!(matches!(
        Load {
            required_check: None,
            ..load
        }
        .admit(store, key),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
}

fn evaluate(
    store: &mut SqliteTaskStore,
    cas: &LocalArtifacts,
    worker: &str,
    slot: &CheckSlot,
    commit: &str,
    verdict: Verdict,
) {
    let report = EmptyOutputSlot {
        coordinate: format!("asset_coordinate:{}", blob_digest(b"quality coordinate")),
        binding: format!("asset_binding:{}", blob_digest(b"quality binding")),
        asset: "quality-report".into(),
    };
    let outputs = MaterializedOutputContract::new(vec![report.clone()]).unwrap();
    let contract = CheckedOutputContract::new(outputs, vec![slot.clone()]).unwrap();
    let evaluator = Invocation {
        id: InvocationId {
            // Give the evaluator a stable run identity without changing the
            // capture receipt's invocation or creating a second load root.
            run: slot.subject_commit.clone(),
            revision: "v1".into(),
            task: commit.into(),
        },
        definition: blob_digest(b"fixture native quality evaluation"),
        inputs: blob_digest(slot.subject.result_id.as_bytes()),
        output_contract: contract.digest(),
        loss_policy: LossPolicy::Hold,
    };
    store.submit_checked_outputs(&evaluator, &contract).unwrap();
    let fence = store
        .claim(&evaluator.id, worker, 60_000)
        .unwrap()
        .unwrap()
        .fence;
    let report_bytes = b"fixture quality report";
    let artifact = cas.install(&report_bytes[..], 32, deadline()).unwrap();
    let check = ProposedCheck {
        contract: slot.contract.clone(),
        subject: slot.subject.clone(),
        verdict,
    };
    let bundle = ResultBundle::new(
        &store.deployment().namespace,
        ProposedOutcome::Succeeded {
            returned: None,
            outputs: vec![OutputEvidence {
                coordinate: report.coordinate,
                binding: report.binding,
                coverage: Coverage::Materialized(artifact),
            }],
            checks: vec![check.clone()],
        },
    )
    .unwrap();
    store
        .complete_local_materializations(
            &Completion {
                fence,
                commit: commit.into(),
                status: OutcomeStatus::Succeeded,
                outcome: bundle.outcome_digest(),
            },
            &bundle,
            cas,
            32,
            deadline(),
        )
        .unwrap();
    assert_eq!(store.checks(commit).unwrap(), [check]);
}

pub(super) fn check_fresh_fence(
    path: &Path,
    root: &Invocation,
    key: &str,
    load: Load<'_>,
    cas: &LocalArtifacts,
) {
    let mut store = SqliteTaskStore::open_sensor_fixture(path, false).unwrap();
    let id = &root.id;
    let slot = load.required_check.unwrap();
    let attachment: (String, String, String, String, String) = store
        .conn
        .query_row(
            "SELECT contract, subject_commit, materialization, result_id, evaluation_commit
         FROM sensor_root_check WHERE (run, revision, task) = (?1, ?2, ?3)",
            [&id.run, &id.revision, &id.task],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            },
        )
        .unwrap();
    assert_eq!(
        attachment,
        (
            slot.contract.clone(),
            slot.subject_commit.clone(),
            slot.subject.materialization_id.clone(),
            slot.subject.result_id.clone(),
            PASS.into(),
        )
    );
    assert!(matches!(
        load.admit_with_check(&mut store, key, Some(OTHER_PASS)),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(counts(&store, id), (1, 1, 1, 0));

    let worker = store.register_worker("fresh-checked-load-worker").unwrap();
    let other = store
        .register_worker("crossed-checked-load-worker")
        .unwrap();
    let selected = store
        .plan_protected_inputs(&load.recipe.as_request())
        .unwrap();
    let pin = DestinationPin::for_fixture(&selected);
    assert_eq!(&pin.intent, load.intent);
    assert_eq!(&pin.admission, load.admission);
    let input = &selected.batches()[0].batch.materializations[0];
    assert_eq!(
        cas.read_verified(&input.artifact, BATCH_BYTES.len() as u64, deadline())
            .unwrap(),
        BATCH_BYTES
    );
    assert!(store.claim(id, &worker, 60_000).unwrap().is_none());
    assert!(
        store
            .claim_consumption(id, &worker, 60_000, load.admission, load.intent)
            .unwrap()
            .is_none()
    );
    let fence = Gate::reserve_gated_consumption(
        &mut store,
        id,
        &worker,
        60_000,
        load.admission,
        load.intent,
    )
    .unwrap()
    .expect("fresh reservation of the original checked root");
    assert_eq!(&fence.invocation, id);
    assert_eq!(&fence.deployment, load.deployment);
    assert_eq!(fence.worker_incarnation, worker);
    assert_eq!(fence.epoch, 1);
    assert!(matches!(
        Gate::authorize_gated_dispatch(
            &mut store,
            &Fence {
                worker_incarnation: other,
                ..fence.clone()
            },
        ),
        Err(CommandError::Rejected(Rejection::Stale))
    ));

    // Even this real worker cannot exchange the accepted PASS for acceptance
    // of the load. No destination role or receipt is present in this fixture.
    let bundle = restart_bundle(ReturnValue::Bool(true));
    let unconfirmed = Completion {
        fence: fence.clone(),
        commit: "unconfirmed-checked-load".into(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    assert!(matches!(
        store.complete_bundle(&unconfirmed, &bundle),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let reader = SqliteTaskStore::open_sensor_fixture(path, true).unwrap();
    assert_eq!(counts(&reader, id), (1, 1, 1, 1));
    assert_eq!(attachments(&reader), 1);
    assert_eq!(
        gate(&reader.conn, &fence.attempt).unwrap(),
        Some(DispatchGate::Reserved)
    );
    assert_eq!(reader.lookup(&unconfirmed.commit).unwrap(), None);
    assert_eq!(reader.lookup_consumption_reconciliation(id).unwrap(), None);
    assert_eq!(
        reader
            .consumed_input(load.intent.scope(), &load.intent.inputs()[0])
            .unwrap(),
        None
    );
    println!(
        "SENSOR_EXACT_PASS run={} capture={} materialization={} evaluation={PASS} epoch={} gate=reserved sensor_runs=1 destination_calls=0",
        id.run, slot.subject_commit, slot.subject.materialization_id, fence.epoch,
    );
    drop(reader);

    // Consume the actual fresh command ACK in this test only. There is no
    // reviewed writer entry for this root, so stop before any destination I/O.
    assert!(Gate::authorize_gated_dispatch(&mut store, &fence).unwrap());
    drop(store);
    let mut store = SqliteTaskStore::open_sensor_fixture(path, false).unwrap();
    assert!(!Gate::authorize_gated_dispatch(&mut store, &fence).unwrap());
    assert!(
        Gate::reserve_gated_consumption(
            &mut store,
            id,
            &worker,
            60_000,
            load.admission,
            load.intent
        )
        .unwrap()
        .is_none()
    );
    assert_eq!(store.cancel(id).unwrap(), Cancellation::HeldForRecovery);
    drop(store);

    let reader = SqliteTaskStore::open_sensor_fixture(path, true).unwrap();
    let held = reader.inspect_held_consumption(id).unwrap().unwrap();
    let pass = SensorPassPin {
        slot: slot.clone(),
        evaluation_commit: PASS.into(),
    };
    let mut pin = SensorHeldPin {
        deployment: &fence.deployment,
        invocation: root,
        recipe: load.recipe,
        intent: load.intent,
        writes: load.admission.writes(),
        attempt: &fence.attempt,
        epoch: fence.epoch,
        hold_generation: held.hold.summary.generation,
        required_pass: Some(&pass),
    };
    check_sensor_held_pin(path, &pin).unwrap();
    pin.hold_generation += 1;
    assert!(matches!(
        check_sensor_held_pin(path, &pin),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    pin.hold_generation -= 1;
    pin.required_pass = None;
    assert!(matches!(
        check_sensor_held_pin(path, &pin),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(counts(&reader, id), (1, 1, 1, 1));
    assert_eq!(
        gate(&reader.conn, &fence.attempt).unwrap(),
        Some(DispatchGate::Authorized)
    );
    assert_eq!(reader.lookup_consumption_reconciliation(id).unwrap(), None);
    assert_eq!(
        reader
            .consumed_input(load.intent.scope(), &load.intent.inputs()[0])
            .unwrap(),
        None
    );
    println!(
        "SENSOR_FRESH_FENCE run={} definition={} operation={} attempt={} epoch={} hold={} grant=acknowledged replay=false destination_calls=0",
        id.run,
        root.definition,
        load.intent.operation(),
        fence.attempt,
        fence.epoch,
        held.hold.summary.generation,
    );
}
