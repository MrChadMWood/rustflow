use super::*;
use crate::{destination_inbox::Inbox, native_artifacts::LocalArtifacts, test_scratch::Scratch};
use flow_core::capture_order::InitialBoundary;
use flow_model::{
    identity::blob_digest,
    native_consumption::{
        DestinationEvidence, ProtectedConsumptionCommands, ProtectedConsumptionIntent,
        contract_digest,
    },
    native_selection::CaptureSelectionRequest,
    native_task::{Cancellation, EmptyCapture},
    protected_admission::{StableKey, WriteScope, WriteSet},
    result_bundle::{
        Coverage, EmptyOutputSlot, MaterializedOutputContract, OutputEvidence, ProposedOutcome,
        ResultBundle,
    },
};
use std::{collections::BTreeMap, num::NonZeroU64, os::unix::fs::DirBuilderExt, time::Instant};

const WS: &str = "workspace:r128:0123456789abcdef0123456789abcdef";
const RUN: &str = "incremental";
const HELD_RUN: &str = "held-consumer";
const EMPTY_RUN: &str = "empty-producer";
const SIBLING_RUN: &str = "held-producer";

fn invocation(task: &str, output_contract: String) -> Invocation {
    Invocation {
        id: InvocationId {
            run: RUN.into(),
            revision: "rev".into(),
            task: task.into(),
        },
        definition: blob_digest(b"def"),
        inputs: blob_digest(b"inputs"),
        output_contract,
        loss_policy: LossPolicy::Hold,
    }
}

#[test]
fn exact_consumption_uses_the_catalog_snapshot_not_a_later_confirmation() {
    consumption_journey(false);
}

#[test]
fn exact_cross_run_delivery_reads_the_held_invocation_at_the_catalog_cut() {
    consumption_journey(true);
}

fn consumption_journey(cross_run: bool) {
    let scratch = Scratch::new("catalog-consumption");
    let db = scratch.path().join("native.sqlite");
    let mut writer = SqliteTaskStore::initialize(&db, WS).unwrap();
    let worker = writer.register_worker("worker").unwrap();
    let deployment = writer.deployment().clone();
    let reader = SqliteTaskStore::open_read_only(&db).unwrap();
    let cas_path = scratch.path().join("cas");
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&cas_path)
        .unwrap();
    let cas = LocalArtifacts::initialize(&cas_path, WS).unwrap();
    let deadline = || Instant::now() + Duration::from_secs(5);
    let artifact = cas.install(&b"{}"[..], 2, deadline()).unwrap();
    let slot = EmptyOutputSlot {
        coordinate: format!("asset_coordinate:{}", blob_digest(b"orders coordinate")),
        binding: format!("asset_binding:{}", blob_digest(b"orders binding")),
        asset: "orders".into(),
    };
    let outputs = MaterializedOutputContract::new(vec![slot.clone()]).unwrap();
    let bundle = ResultBundle::new(
        WS,
        ProposedOutcome::Succeeded {
            returned: None,
            checks: vec![],
            outputs: vec![OutputEvidence {
                coordinate: slot.coordinate,
                binding: slot.binding,
                coverage: Coverage::Materialized(artifact),
            }],
        },
    )
    .unwrap();
    let schema = blob_digest(b"schema");
    let mut capture = |expected_revision: i64, commit: &str, run: &str| {
        let envelope = EmptyCapture {
            source: "orders".into(),
            expected_revision,
            next_cursor: blob_digest(&expected_revision.to_le_bytes()),
            window: blob_digest(format!("window-{expected_revision}").as_bytes()),
            schema: schema.clone(),
        };
        let mut task = invocation(commit, outputs.digest());
        task.id.run = run.into();
        writer
            .submit_capture_batch(&task, &outputs, "orders", expected_revision)
            .unwrap();
        let admission = writer.claim(&task.id, &worker, 60_000).unwrap().unwrap();
        writer
            .complete_local_capture_batch(
                &Completion {
                    fence: admission.fence,
                    commit: commit.into(),
                    status: OutcomeStatus::Succeeded,
                    outcome: envelope
                        .batch_outcome_digest(&bundle.outcome_digest())
                        .unwrap(),
                },
                &bundle,
                &envelope,
                &cas,
                2,
                deadline(),
            )
            .unwrap()
    };
    let first = capture(0, "capture-original", RUN);
    let sibling = capture(
        1,
        "capture-sibling",
        if cross_run { SIBLING_RUN } else { RUN },
    );
    let original = reader
        .materializations(&first.completion.commit)
        .unwrap()
        .remove(0);
    let other = reader
        .materializations(&sibling.completion.commit)
        .unwrap()
        .remove(0);
    assert_eq!(original.artifact, other.artifact);
    assert_ne!(original.id, other.id);

    let inputs = [original.id.clone()];
    let reader_digest = blob_digest(b"normalizer");
    let readers = BTreeMap::from([(schema, reader_digest)]);
    let policy = blob_digest(b"processing-policy");
    let request = CaptureSelectionRequest {
        consumer: "loader",
        target: "warehouse",
        target_incarnation: "v1",
        generation: NonZeroU64::MIN,
        policy: &policy,
        source: "orders",
        cut: 2,
        after: 0,
        limit: 2,
        readers: &readers,
        exact_inputs: Some(&inputs),
    };
    let plan = writer.plan_capture_inputs(&request).unwrap();
    let operation = "write-original";
    let intent = ProtectedConsumptionIntent::for_selection(&plan, operation).unwrap();
    let key = |s| StableKey::new(s).unwrap();
    let writes = WriteSet::new(key(WS), &[WriteScope::Resource(key("inbox"))]).unwrap();
    let mut load = invocation("load", contract_digest(&plan, operation).unwrap());
    load.inputs = plan.digest().into();
    writer
        .submit_consumption(&load, &request, operation, &writes)
        .unwrap();
    let fence = writer
        .claim(&load.id, &worker, 60_000)
        .unwrap()
        .unwrap()
        .fence;
    let selection = CatalogConsumptionSelection {
        deployment: deployment.clone(),
        capture: ExactCaptureRequest::from_request(&request).unwrap(),
        producer_commit: first.completion.commit.clone(),
        consumer_invocation: load.id.clone(),
        operation: operation.into(),
    };
    let ids = std::slice::from_ref(&load.id);
    let export = |selection: &CatalogConsumptionSelection| {
        reader.read_catalog_export_with_consumption(RUN, &[], &[], ids, selection)
    };
    assert_eq!(
        export(&selection).unwrap().2.evidence,
        CatalogConsumptionEvidence::Unknown
    );
    assert!(matches!(
        writer.read_catalog_export_with_consumption(RUN, &[], &[], ids, &selection),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));

    // Deterministic interleaving on real WAL connections: the export has
    // already read the accepted run and invocation when the writer commits.
    let inbox_path = scratch.path().join("inbox.sqlite");
    let mut inbox = Inbox::initialize(&inbox_path, &intent.scope_digest(), &writes).unwrap();
    let (old_run, old_invocations, (old_point, confirmation, accepted)) = reader
        .read_catalog_run_selection(RUN, &[], &[], ids, |pinned, _| {
            let confirmation = inbox.apply(&intent, &writes).unwrap();
            let accepted = writer
                .complete_consumption(
                    &Completion {
                        fence,
                        commit: "load-confirmed".into(),
                        status: OutcomeStatus::Succeeded,
                        outcome: confirmation.outcome_digest(),
                    },
                    &request,
                    &DestinationEvidence {
                        scope: confirmation.scope(),
                        operation,
                        selection_digest: plan.digest(),
                        applied: &inputs,
                        receipt_digest: confirmation.receipt_digest(),
                        changed_rows: confirmation.changed_rows(),
                    },
                    |retained| {
                        if inbox.lookup(&intent).unwrap().as_ref() == Some(retained) {
                            Ok(())
                        } else {
                            Err(flow_model::Error("UNCONFIRMED"))
                        }
                    },
                )
                .unwrap();
            let old_point = reader.read_catalog_consumption_at(pinned, &selection)?;
            Ok((old_point, confirmation, accepted))
        })
        .unwrap();
    assert_eq!(old_point.evidence, CatalogConsumptionEvidence::Unknown);
    assert_eq!(old_point.producer_receipt, first);
    assert_eq!(old_run.tasks.len(), 2 - usize::from(cross_run));
    assert!(old_invocations[0].as_ref().unwrap().accepted.is_none());
    assert_eq!(inbox.effect_count().unwrap(), 1);
    drop(inbox);
    drop(writer);
    drop(cas);
    // The catalog cannot contact the destination or CAS for its positive.
    std::fs::remove_file(&inbox_path).unwrap();
    std::fs::remove_dir_all(&cas_path).unwrap();

    let (new_run, new_invocations, new_point) = export(&selection).unwrap();
    assert_eq!(new_run.deployment, deployment);
    assert_eq!(new_point.requested, selection);
    assert_eq!(new_point.input_selection_digest, plan.digest());
    assert_eq!(new_point.producer_receipt, first);
    assert_eq!(new_point.materialization, original);
    assert_eq!(new_run.tasks.len(), 3 - usize::from(cross_run));
    assert!(new_run.tasks.iter().any(|row| row.receipt == first));
    assert!(new_run.tasks.iter().any(|row| row.receipt == accepted));
    assert_eq!(
        new_invocations[0].as_ref().unwrap().accepted.as_ref(),
        Some(&accepted)
    );
    assert_eq!(
        new_point.evidence,
        CatalogConsumptionEvidence::Confirmed(Box::new(CatalogConfirmedConsumption {
            consumer_receipt: accepted,
            confirmation,
        }))
    );

    let unknown_request =
        |req: CaptureSelectionRequest<'_>| ExactCaptureRequest::from_request(&req).unwrap();
    let sibling_inputs = [other.id];
    let sibling_selection = CatalogConsumptionSelection {
        capture: unknown_request(CaptureSelectionRequest {
            exact_inputs: Some(&sibling_inputs),
            ..request
        }),
        producer_commit: sibling.completion.commit.clone(),
        ..selection.clone()
    };
    // The parent regression established that a competing native confirmation
    // cannot cross the catalog transaction. Now retain the exact delivery cut
    // while composing it with a later completed-empty source window.
    let mut writer = SqliteTaskStore::open(&db).unwrap();
    let empty = EmptyCapture {
        source: request.source.into(),
        expected_revision: request.cut,
        next_cursor: blob_digest(b"empty cursor"),
        schema: blob_digest(b"schema with no landing reader"),
        window: blob_digest(b"empty window"),
    };
    let mut empty_task = invocation(
        "capture-empty",
        EmptyCapture::contract_for(&empty.source, empty.expected_revision).unwrap(),
    );
    if cross_run {
        empty_task.id.run = EMPTY_RUN.into();
    }
    writer.submit(&empty_task).unwrap();
    let fence = writer
        .claim(&empty_task.id, &worker, 60_000)
        .unwrap()
        .unwrap()
        .fence;
    let empty_receipt = writer
        .complete_empty_capture(
            &Completion {
                fence,
                commit: "capture-empty".into(),
                status: OutcomeStatus::Succeeded,
                outcome: empty.outcome_digest().unwrap(),
            },
            &empty,
        )
        .unwrap();
    let hold_request = sibling_selection.capture.as_request();
    let hold_plan = writer.plan_capture_inputs(&hold_request).unwrap();
    let hold_operation = "write-sibling";
    let mut held_task = invocation("held", contract_digest(&hold_plan, hold_operation).unwrap());
    if cross_run {
        held_task.id.run = HELD_RUN.into();
    }
    held_task.inputs = hold_plan.digest().into();
    let held_admission = writer
        .submit_protected_consumption(&held_task, &hold_request, hold_operation, &writes)
        .unwrap();
    let held_intent =
        ProtectedConsumptionIntent::for_selection(&hold_plan, hold_operation).unwrap();
    writer
        .claim_consumption(
            &held_task.id,
            &worker,
            60_000,
            &held_admission,
            &held_intent,
        )
        .unwrap()
        .unwrap();
    assert_eq!(
        writer.cancel(&held_task.id).unwrap(),
        Cancellation::HeldForRecovery
    );
    let original_hold = writer.inspect_hold(&held_task.id).unwrap().unwrap();
    drop(writer);

    let window_request = CaptureSelectionRequest {
        cut: request.cut + 1,
        ..request
    };
    let window_recipe = ExactCaptureRequest::from_request(&window_request).unwrap();
    let window_pins = CatalogCaptureWindowSelection {
        deployment: &deployment,
        original: &window_recipe,
        producer_commit: &selection.producer_commit,
        empty: InitialBoundary {
            commit: &empty_receipt.completion.commit,
            revision: window_request.cut,
        },
        empty_window: &empty.window,
    };
    let pending = CaptureSelectionRequest {
        exact_inputs: None,
        ..window_request
    };
    let held = CatalogConsumptionSelection {
        consumer_invocation: held_task.id,
        operation: hold_operation.into(),
        ..sibling_selection.clone()
    };
    let delivery = CatalogCaptureWindowDeliverySelection {
        producer_run: RUN,
        confirmed: &selection,
        confirmation_commit: "load-confirmed",
        held: &held,
        held_attempt: &original_hold.summary.attempt,
        hold_generation: original_hold.summary.generation,
    };
    let export_joined =
        |pending: &CaptureSelectionRequest<'_>,
         delivery: &CatalogCaptureWindowDeliverySelection<'_>| {
            if cross_run {
                reader.read_catalog_export_with_cross_run_capture_delivery(
                    RUN,
                    &window_pins,
                    pending,
                    &CatalogCrossRunCaptureDeliverySelection {
                        delivery: CatalogCaptureWindowDeliverySelection { ..*delivery },
                        empty_run: EMPTY_RUN,
                        held_producer_run: SIBLING_RUN,
                        #[cfg(target_os = "linux")]
                        recency: None,
                    },
                )
            } else {
                reader.read_catalog_export_with_capture_delivery(
                    RUN,
                    &window_pins,
                    pending,
                    delivery,
                )
            }
        };
    let native_before = std::fs::read(&db).unwrap();
    let (display, window, confirmed, held_point) = export_joined(&pending, &delivery).unwrap();
    assert_eq!(window.empty_receipt, empty_receipt);
    assert_eq!(window.completed_empty, empty);
    assert_eq!(confirmed, new_point);
    assert_eq!(confirmed.requested.capture.as_request().cut, 2);
    assert_eq!(window.pending.selection.batches(), hold_plan.batches());
    assert_eq!(
        held_point.recovery_hold,
        Some(CatalogRecoveryHold::Scoped(original_hold.clone())),
    );
    assert_eq!(held_point.invocation, held.consumer_invocation);
    assert_eq!(held_point.captured_at, display.captured_at);
    assert!(held_point.accepted.is_none());
    if cross_run {
        assert!(matches!(
            reader.read_catalog_export_with_capture_delivery(
                RUN,
                &window_pins,
                &pending,
                &delivery
            ),
            Err(CommandError::Rejected(Rejection::Invalid))
        ));
        assert!(matches!(
            reader.read_catalog_export(
                RUN,
                &[],
                &[],
                std::slice::from_ref(&held.consumer_invocation)
            ),
            Err(CommandError::Rejected(Rejection::Invalid))
        ));
        for (empty_run, held_producer_run) in [(SIBLING_RUN, EMPTY_RUN), (RUN, SIBLING_RUN)] {
            assert!(matches!(
                reader.read_catalog_export_with_cross_run_capture_delivery(
                    RUN,
                    &window_pins,
                    &pending,
                    &CatalogCrossRunCaptureDeliverySelection {
                        delivery: CatalogCaptureWindowDeliverySelection { ..delivery },
                        empty_run,
                        held_producer_run,
                        #[cfg(target_os = "linux")]
                        recency: None,
                    },
                ),
                Err(CommandError::Rejected(Rejection::Conflict))
            ));
        }
    }
    let later_confirmation = CatalogConsumptionSelection {
        capture: window_recipe.clone(),
        ..selection.clone()
    };
    let crossed_hold = CatalogConsumptionSelection {
        operation: "different-operation".into(),
        ..held.clone()
    };
    for crossed in [
        CatalogCaptureWindowDeliverySelection {
            confirmed: &later_confirmation,
            ..delivery
        },
        CatalogCaptureWindowDeliverySelection {
            held: &crossed_hold,
            ..delivery
        },
        CatalogCaptureWindowDeliverySelection {
            held_attempt: "different-attempt",
            ..delivery
        },
        CatalogCaptureWindowDeliverySelection {
            confirmation_commit: "different-confirmation",
            ..delivery
        },
        CatalogCaptureWindowDeliverySelection {
            producer_run: "other-run",
            ..delivery
        },
    ] {
        assert!(matches!(
            export_joined(&pending, &crossed),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
    }
    let other_scope = CaptureSelectionRequest {
        consumer: "independent",
        ..pending
    };
    assert!(matches!(
        export_joined(&other_scope, &delivery),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(std::fs::read(&db).unwrap(), native_before);
    assert_eq!(
        export(&sibling_selection).unwrap().2.evidence,
        CatalogConsumptionEvidence::Unknown
    );
    let grouped = [inputs[0].clone(), sibling_inputs[0].clone()];
    assert!(matches!(
        export(&CatalogConsumptionSelection {
            capture: unknown_request(CaptureSelectionRequest {
                exact_inputs: Some(&grouped),
                ..request
            }),
            ..selection.clone()
        }),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    assert_eq!(
        export(&CatalogConsumptionSelection {
            capture: unknown_request(CaptureSelectionRequest {
                consumer: "independent",
                ..request
            }),
            ..selection.clone()
        })
        .unwrap()
        .2
        .evidence,
        CatalogConsumptionEvidence::Unknown
    );
    for wrong in [
        CatalogConsumptionSelection {
            capture: sibling_selection.capture.clone(),
            ..selection.clone()
        },
        CatalogConsumptionSelection {
            consumer_invocation: first.completion.fence.invocation,
            ..selection.clone()
        },
        CatalogConsumptionSelection {
            operation: "other-operation".into(),
            ..selection.clone()
        },
        CatalogConsumptionSelection {
            capture: unknown_request(CaptureSelectionRequest {
                policy: &blob_digest(b"other-policy"),
                ..request
            }),
            ..selection.clone()
        },
        CatalogConsumptionSelection {
            // The original is present even at this cut. Presence is not a
            // substitute for the native confirmation's exact selection.
            capture: unknown_request(CaptureSelectionRequest { cut: 1, ..request }),
            ..selection.clone()
        },
    ] {
        assert!(matches!(
            export(&wrong),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
    }
    assert!(matches!(
        export(&CatalogConsumptionSelection {
            deployment: Deployment {
                incarnation: "other-deployment".into(),
                ..deployment
            },
            ..selection
        }),
        Err(CommandError::Rejected(Rejection::Stale))
    ));

    // Even an index row pointing at a genuine, valid receipt cannot confer
    // consumption on a same-byte sibling missing from that receipt.
    SqliteTaskStore::open(&db)
        .unwrap()
        .conn
        .execute(
            "INSERT INTO consumed_input VALUES (?1, ?2, 'load-confirmed')",
            params![plan.scope().digest(), sibling_inputs[0]],
        )
        .unwrap();
    assert!(matches!(
        export(&sibling_selection),
        Err(CommandError::Format)
    ));
}
