use super::*;
use crate::{native_artifacts::LocalArtifacts, test_scratch::Scratch};
use flow_core::capture_order::{
    AcceptancePolicy, Decision, InitialBoundary, Requirement, UnsatisfiedAction,
};
use flow_model::{
    identity::blob_digest,
    native_consumption::{ConsumptionConfirmation, DestinationEvidence, contract_digest},
    native_selection::CaptureSelectionRequest,
    native_task::EmptyCapture,
    protected_admission::{StableKey, WriteScope, WriteSet},
    result_bundle::{
        Coverage, EmptyOutputSlot, MaterializedOutputContract, OutputEvidence, ProposedOutcome,
        ResultBundle,
    },
};
use std::{num::NonZeroU64, time::Instant};

const WS: &str = "workspace:r128:0123456789abcdef0123456789abcdef";

fn invocation(run: &str, pin: String) -> Invocation {
    Invocation {
        id: InvocationId {
            run: run.into(),
            revision: "rev".into(),
            task: "root".into(),
        },
        definition: blob_digest(b"def"),
        inputs: blob_digest(b"inputs"),
        output_contract: pin,
        loss_policy: LossPolicy::Hold,
    }
}

fn claim(
    store: &mut SqliteTaskStore,
    inv: &Invocation,
    worker: &str,
    outcome: String,
) -> Completion {
    Completion {
        fence: store.claim(&inv.id, worker, 60_000).unwrap().unwrap().fence,
        commit: inv.id.run.clone(),
        status: OutcomeStatus::Succeeded,
        outcome,
    }
}

fn seed(
    writer: &mut SqliteTaskStore,
    worker: &str,
    artifacts: &LocalArtifacts,
    cut: i64,
) -> String {
    let deadline = || Instant::now() + Duration::from_secs(5);
    let artifact = artifacts.install(&b"x"[..], 1, deadline()).unwrap();
    let slot = EmptyOutputSlot {
        coordinate: format!("asset_coordinate:{}", blob_digest(b"coord")),
        binding: format!("asset_binding:{}", blob_digest(b"binding")),
        asset: "orders".into(),
    };
    let contract = MaterializedOutputContract::new(vec![slot.clone()]).unwrap();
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
    for revision in 1..=cut {
        let capture = EmptyCapture {
            source: "orders".into(),
            expected_revision: revision - 1,
            next_cursor: blob_digest(b"cursor"),
            schema: schema.clone(),
            window: blob_digest(match revision {
                1 => b"Wednesday",
                3 => b"Thursday",
                4 => b"Tuesday",
                _ => b"other",
            }),
        };
        let run = format!("capture-{revision}");
        if revision == 2 {
            let inv = invocation(&run, capture.contract_digest().unwrap());
            writer.submit(&inv).unwrap();
            let completion = claim(writer, &inv, worker, capture.outcome_digest().unwrap());
            writer
                .complete_empty_capture(&completion, &capture)
                .unwrap();
        } else {
            let inv = invocation(&run, contract.digest());
            writer
                .submit_capture_batch(&inv, &contract, "orders", revision - 1)
                .unwrap();
            let completion = claim(
                writer,
                &inv,
                worker,
                capture
                    .batch_outcome_digest(&bundle.outcome_digest())
                    .unwrap(),
            );
            writer
                .complete_local_capture_batch(
                    &completion,
                    &bundle,
                    &capture,
                    artifacts,
                    1,
                    deadline(),
                )
                .unwrap();
        }
    }
    schema
}

#[test]
fn ordered_claim_waits_then_reserves_after_exact_scoped_confirmation() {
    prove_ordered_claims(NativeSchema::Configured);
}

#[test]
fn ordered_claims_and_dispatch_use_legacy_scope_schema_in_private_fixtures() {
    for schema in [NativeSchema::FreshnessFixture, NativeSchema::SensorFixture] {
        prove_ordered_claims(schema);
    }
}

fn prove_ordered_claims(native_schema: NativeSchema) {
    use crate::destination_inbox::Inbox;
    use flow_model::native_consumption::{ProtectedConsumptionIntent, protected_admission};

    let scratch = Scratch::new("ordered-reservation");
    let path = scratch.path().join("coord");
    let mut store = SqliteTaskStore::initialize_schema(&path, WS, native_schema).unwrap();
    let authority = store.deployment().clone();
    let worker = store.register_worker("worker").unwrap();
    let artifacts = LocalArtifacts::initialize(scratch.path(), WS).unwrap();
    let schema = seed(&mut store, &worker, &artifacts, 3);
    let earlier = [store.materializations("capture-1").unwrap().remove(0).id];
    let later = [store.materializations("capture-3").unwrap().remove(0).id];
    let policy = blob_digest(b"only-ordered");
    let readers = BTreeMap::from([(schema, blob_digest(b"reader"))]);
    let req = |consumer, inputs, after| CaptureSelectionRequest {
        consumer,
        target: "warehouse",
        target_incarnation: "v1",
        generation: NonZeroU64::MIN,
        source: "orders",
        cut: 3,
        policy: &policy,
        after,
        limit: 2,
        readers: &readers,
        exact_inputs: Some(inputs),
    };
    let earlier_req = req("ordered", &earlier, 0);
    let later_req = req("ordered", &later, 2);
    let scope = ConsumptionScope::new(WS, "ordered", "warehouse", "v1", NonZeroU64::MIN).unwrap();
    let initial = InitialBoundary {
        revision: 1,
        commit: "capture-1",
    };
    let edge = CaptureOrderSuffix {
        prior: initial,
        first: InitialBoundary {
            revision: 3,
            commit: "capture-3",
        },
    };
    let writes = WriteSet::new(
        StableKey::new(WS).unwrap(),
        &[WriteScope::Resource(StableKey::new("inbox").unwrap())],
    )
    .unwrap();
    assert!(
        store
            .bind_ordered_capture_scope(
                &Deployment {
                    incarnation: "wrong".into(),
                    ..authority.clone()
                },
                &scope,
                "orders",
                &policy,
                initial
            )
            .is_err()
    );
    store
        .bind_ordered_capture_scope(&authority, &scope, "orders", &policy, initial)
        .unwrap();
    let exact_later = ExactCaptureRequest::from_request(&later_req).unwrap();
    let id = |key| invocation(key, blob_digest(b"placeholder")).id;
    let later_id = id("later-run");
    let definition = blob_digest(b"def");
    assert!(
        store
            .submit_ordered_gated_consumption(
                later_id.clone(),
                definition.clone(),
                &scope,
                &exact_later,
                OrderedCaptureBoundary::Initial,
                &writes
            )
            .is_err()
    );
    let grouped = [earlier[0].clone(), later[0].clone()];
    assert!(
        store
            .submit_ordered_gated_consumption(
                id("grouped"),
                definition.clone(),
                &scope,
                &ExactCaptureRequest::from_request(&req("ordered", &grouped, 0)).unwrap(),
                OrderedCaptureBoundary::Initial,
                &writes
            )
            .is_err()
    );
    store
        .submit_ordered_gated_consumption(
            later_id.clone(),
            definition.clone(),
            &scope,
            &exact_later,
            OrderedCaptureBoundary::After(edge),
            &writes,
        )
        .unwrap();
    let v1_after = format!(
        r#"["rustflow/ordered-gated-capture/v1",{{"exact":{},"edge":[[1,"capture-1"],[3,"capture-3"]]}}]"#,
        serde_json::to_string(&exact_later.canonical_json()).unwrap()
    );
    assert_eq!(
        consumption::read_gated_recipe(&store.conn, &later_id).unwrap(),
        Some(v1_after)
    );
    let reader = SqliteTaskStore::load_existing_schema(
        connect_with_access(&path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap(),
        native_schema,
    )
    .unwrap();
    let match_recipe =
        |id: &InvocationId, definition: &str, exact: &ExactCaptureRequest, writes: &WriteSet| {
            reader.matches_ordered_gated_consumption(
                &authority,
                id,
                definition,
                &scope,
                exact,
                OrderedCaptureBoundary::After(edge),
                edge.first,
                writes,
            )
        };
    let mut peer =
        SqliteTaskStore::load_existing_schema(connect(&path).unwrap(), native_schema).unwrap();
    let writer = peer
        .conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .unwrap();
    assert!(match_recipe(&later_id, &definition, &exact_later, &writes).unwrap());
    assert!(!match_recipe(&id("absent"), &definition, &exact_later, &writes).unwrap());
    assert!(
        match_recipe(
            &later_id,
            &blob_digest(b"different-definition"),
            &exact_later,
            &writes
        )
        .is_err()
    );
    assert!(
        match_recipe(
            &later_id,
            &definition,
            &ExactCaptureRequest::from_request(&earlier_req).unwrap(),
            &writes
        )
        .is_err()
    );
    let wrong_writes = WriteSet::new(
        StableKey::new(WS).unwrap(),
        &[WriteScope::Resource(StableKey::new("other-inbox").unwrap())],
    )
    .unwrap();
    assert!(match_recipe(&later_id, &definition, &exact_later, &wrong_writes).is_err());
    writer.rollback().unwrap();
    let pins = |store: &SqliteTaskStore, request: &CaptureSelectionRequest| {
        let selection = store.plan_capture_inputs(request).unwrap();
        let operation = selection
            .scope()
            .application_digest(&request.exact_inputs.unwrap()[0])
            .unwrap();
        (
            ProtectedConsumptionIntent::for_selection(&selection, &operation).unwrap(),
            protected_admission(&selection, &operation, writes.clone()).unwrap(),
        )
    };
    let (later_intent, later_admission) = pins(&store, &later_req);
    assert!(
        store
            .reserve_ordered_gated_consumption(
                &later_id,
                &worker,
                60_000,
                &later_admission,
                &later_intent
            )
            .unwrap()
            .is_none()
    );
    let alternate = id("alternate-run");
    store
        .submit_planned_gated_consumption(
            alternate.clone(),
            definition.clone(),
            &[],
            &later_req,
            later_intent.operation(),
            &writes,
        )
        .unwrap();
    assert!(store.claim(&later_id, &worker, 60_000).unwrap().is_none());
    assert!(
        store
            .reserve_gated_consumption(&alternate, &worker, 60_000, &later_admission, &later_intent)
            .unwrap()
            .is_none()
    );
    let consume = |store: &mut SqliteTaskStore,
                   request: &CaptureSelectionRequest,
                   intent: &ProtectedConsumptionIntent,
                   fence,
                   name: &str| {
        assert!(store.lookup(name).unwrap().is_none());
        assert!(store.authorize_gated_dispatch(&fence).unwrap());
        let path = scratch.path().join(name);
        let mut inbox = Inbox::initialize(&path, &intent.scope_digest(), &writes).unwrap();
        let confirmation = inbox.apply(intent, &writes).unwrap();
        let evidence = DestinationEvidence {
            scope: intent.scope(),
            operation: intent.operation(),
            receipt_digest: confirmation.receipt_digest(),
            selection_digest: intent.selection_digest(),
            applied: intent.inputs(),
            changed_rows: confirmation.changed_rows(),
        };
        store
            .complete_consumption(
                &Completion {
                    fence,
                    commit: name.into(),
                    status: OutcomeStatus::Succeeded,
                    outcome: confirmation.outcome_digest(),
                },
                request,
                &evidence,
                |actual| {
                    if inbox.lookup(intent).unwrap().as_ref() == Some(actual) {
                        Ok(())
                    } else {
                        Err(flow_model::Error("UNCONFIRMED"))
                    }
                },
            )
            .unwrap();
    };
    let foreign_req = req("independent", &earlier, 0);
    let (foreign_intent, foreign_admission) = pins(&store, &foreign_req);
    let foreign = id("foreign-run");
    store
        .submit_planned_gated_consumption(
            foreign.clone(),
            definition.clone(),
            &[],
            &foreign_req,
            foreign_intent.operation(),
            &writes,
        )
        .unwrap();
    let fence = store
        .reserve_gated_consumption(
            &foreign,
            &worker,
            60_000,
            &foreign_admission,
            &foreign_intent,
        )
        .unwrap()
        .unwrap();
    consume(
        &mut store,
        &foreign_req,
        &foreign_intent,
        fence,
        "foreign-confirmation",
    );
    assert!(
        store
            .reserve_ordered_gated_consumption(
                &later_id,
                &worker,
                60_000,
                &later_admission,
                &later_intent
            )
            .unwrap()
            .is_none()
    );
    let first_id = id("first-run");
    store
        .submit_ordered_gated_consumption(
            first_id.clone(),
            definition,
            &scope,
            &ExactCaptureRequest::from_request(&earlier_req).unwrap(),
            OrderedCaptureBoundary::Initial,
            &writes,
        )
        .unwrap();
    let v1_initial = format!(
        r#"["rustflow/ordered-gated-capture/v1",{{"exact":{},"edge":null}}]"#,
        serde_json::to_string(
            &ExactCaptureRequest::from_request(&earlier_req)
                .unwrap()
                .canonical_json()
        )
        .unwrap()
    );
    assert_eq!(
        consumption::read_gated_recipe(&store.conn, &first_id).unwrap(),
        Some(v1_initial)
    );
    let (first_intent, first_admission) = pins(&store, &earlier_req);
    let fence = store
        .reserve_ordered_gated_consumption(
            &first_id,
            &worker,
            60_000,
            &first_admission,
            &first_intent,
        )
        .unwrap()
        .unwrap();
    consume(
        &mut store,
        &earlier_req,
        &first_intent,
        fence,
        "first-confirmation",
    );
    // Confirmation alone does not override an independently reserved write scope.
    let overlapping = invocation("overlapping-writer", blob_digest(b"out"));
    store.submit_scoped(&overlapping, &writes).unwrap();
    let done = claim(&mut store, &overlapping, &worker, blob_digest(b"done"));
    assert!(
        store
            .reserve_ordered_gated_consumption(
                &later_id,
                &worker,
                60_000,
                &later_admission,
                &later_intent
            )
            .unwrap()
            .is_none()
    );
    store.complete(&done).unwrap();
    assert!(
        store
            .reserve_gated_consumption(&later_id, &worker, 60_000, &later_admission, &later_intent)
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .reserve_gated_consumption(&alternate, &worker, 60_000, &later_admission, &later_intent)
            .unwrap()
            .is_none()
    );
    let fence = store
        .reserve_ordered_gated_consumption(
            &later_id,
            &worker,
            60_000,
            &later_admission,
            &later_intent,
        )
        .unwrap()
        .unwrap();
    assert_eq!(fence.epoch, 1);
    let held_scopes: i64 = store
        .conn
        .query_row(
            "SELECT count(*) FROM write_reservation WHERE run = 'later-run' AND released = 0",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(held_scopes, 1);
    let key = |value| StableKey::new(value).unwrap();
    store.cancel(&later_id).unwrap();
    let hold = store.inspect_hold(&later_id).unwrap().unwrap();
    store
        .seal_dispatch_without_authorization(&flow_model::native_dispatch_gate::SealDispatchGate {
            authority: authority.clone(),
            hold: hold.clone(),
            actor: key("operator"),
            reason: key("not-started"),
        })
        .unwrap();
    let replacement = flow_model::native_non_start::NonStartEligibilityRequest {
        authority: authority.clone(),
        original: later_id,
        replacement: alternate,
        attempt: key(&hold.summary.attempt),
        hold_generation: hold.summary.generation,
        actor: key("operator"),
        reason: key("replacement"),
    };
    assert!(matches!(
        store.record_non_start_eligibility(&replacement),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let unprovisioned =
        ConsumptionScope::new(WS, "extra", "warehouse", "v1", NonZeroU64::MIN).unwrap();
    assert!(matches!(
        store.bind_ordered_capture_scope(&authority, &unprovisioned, "orders", &policy, initial),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    store.deactivate().unwrap();
    assert!(SqliteTaskStore::restore_inactive(&path, &scratch.path().join("copy")).is_err());
    assert!(store.activate_restored().is_err());
}

#[test]
fn required_capture_day_waits_after_failed_acceptance_until_exact_reconciliation() {
    use crate::destination_inbox::{Inbox, InboxTerminal};
    use flow_model::{
        native_consumption::{
            ConsumptionReconciliationHistory, ProtectedConsumptionHistory,
            ProtectedConsumptionIntent, ProtectedConsumptionReconciliation, ReconcileConsumption,
            protected_admission,
        },
        native_hold::HoldReason,
    };

    let scratch = Scratch::new("ordered-failed-day");
    let path = scratch.path().join("coord");
    let mut first_worker = SqliteTaskStore::initialize(&path, WS).unwrap();
    let authority = first_worker.deployment().clone();
    let first_worker_id = first_worker.register_worker("wednesday").unwrap();
    let artifacts = LocalArtifacts::initialize(scratch.path(), WS).unwrap();
    let schema = seed(&mut first_worker, &first_worker_id, &artifacts, 3);
    let head = first_worker.checkpoint("orders").unwrap();
    let policy = blob_digest(b"strict-wait-for-repair");
    let scope = ConsumptionScope::new(WS, "ordered", "warehouse", "v1", NonZeroU64::MIN).unwrap();
    let initial = InitialBoundary {
        revision: 1,
        commit: "capture-1",
    };
    let edge = CaptureOrderSuffix {
        prior: initial,
        first: InitialBoundary {
            revision: 3,
            commit: "capture-3",
        },
    };
    let input = |commit| [first_worker.materializations(commit).unwrap().remove(0).id];
    let wed_input = input(initial.commit);
    let thu_input = input(edge.first.commit);
    let readers = BTreeMap::from([(schema, blob_digest(b"reader"))]);
    let request = |inputs, after| CaptureSelectionRequest {
        consumer: "ordered",
        target: "warehouse",
        target_incarnation: "v1",
        generation: NonZeroU64::MIN,
        source: "orders",
        cut: 3,
        policy: &policy,
        after,
        limit: 1,
        readers: &readers,
        exact_inputs: Some(inputs),
    };
    let wed = request(&wed_input, 0);
    let thu = request(&thu_input, 2);
    first_worker
        .bind_ordered_capture_scope(&authority, &scope, "orders", &policy, initial)
        .unwrap();
    let key = |s| StableKey::new(s).unwrap();
    let mut declare = |day, request: &CaptureSelectionRequest, boundary| {
        // Separate destination partitions: Wednesday's reservation must not
        // independently exclude Thursday's writes.
        let writes = WriteSet::new(key(WS), &[WriteScope::Resource(key(day))]).unwrap();
        let id = invocation(day, blob_digest(b"unused")).id;
        first_worker
            .submit_ordered_gated_consumption(
                id.clone(),
                blob_digest(b"delivery-definition"),
                &scope,
                &ExactCaptureRequest::from_request(request).unwrap(),
                boundary,
                &writes,
            )
            .unwrap();
        let selection = first_worker.plan_capture_inputs(request).unwrap();
        let operation = scope
            .application_digest(&request.exact_inputs.unwrap()[0])
            .unwrap();
        let admission = protected_admission(&selection, &operation, writes.clone()).unwrap();
        let inbox = Inbox::initialize(&scratch.path().join(day), &scope.digest(), &writes).unwrap();
        (id, admission, inbox, selection, operation, writes)
    };
    let (wed_id, wed_admission, mut wed_inbox, wed_selection, wed_operation, wed_writes) =
        declare("wednesday", &wed, OrderedCaptureBoundary::Initial);
    let (thu_id, thu_admission, mut thu_inbox, thu_selection, thu_operation, thu_writes) =
        declare("thursday", &thu, OrderedCaptureBoundary::After(edge));
    let wed_intent =
        ProtectedConsumptionIntent::for_selection(&wed_selection, &wed_operation).unwrap();
    let thu_intent =
        ProtectedConsumptionIntent::for_selection(&thu_selection, &thu_operation).unwrap();
    let wed_fence = first_worker
        .reserve_ordered_gated_consumption(
            &wed_id,
            &first_worker_id,
            60_000,
            &wed_admission,
            &wed_intent,
        )
        .unwrap()
        .unwrap();
    assert!(first_worker.authorize_gated_dispatch(&wed_fence).unwrap());
    let original = wed_inbox.apply(&wed_intent, &wed_writes).unwrap();
    let wrong_evidence = DestinationEvidence {
        receipt_digest: &blob_digest(b"not-the-durable-receipt"),
        ..destination_evidence(&original)
    };
    let wrong_confirmation =
        ConsumptionConfirmation::for_selection(&wed_selection, &wrong_evidence).unwrap();
    let failed = Completion {
        fence: wed_fence.clone(),
        commit: "wednesday-unverified".into(),
        status: OutcomeStatus::Succeeded,
        outcome: wrong_confirmation.outcome_digest(),
    };
    assert!(matches!(
        first_worker.complete_consumption(&failed, &wed, &wrong_evidence, |candidate| {
            (wed_inbox.lookup(&wed_intent).unwrap().as_ref() == Some(candidate))
                .then_some(())
                .ok_or(flow_model::Error("UNCONFIRMED"))
        }),
        Err(CommandError::Selection(flow_model::Error(
            "DESTINATION_CONFIRMATION_FAILED"
        )))
    ));
    assert_eq!(first_worker.lookup(&failed.commit).unwrap(), None);
    assert_eq!(
        first_worker.cancel(&wed_id).unwrap(),
        Cancellation::HeldForRecovery
    );
    drop(first_worker);

    let mut later_worker = SqliteTaskStore::open(&path).unwrap();
    let later_worker_id = later_worker.register_worker("thursday").unwrap();
    let held = later_worker
        .inspect_held_consumption(&wed_id)
        .unwrap()
        .unwrap();
    assert_eq!(held.hold.summary.attempt, wed_fence.attempt);
    assert_eq!(
        held.hold.summary.reason,
        HoldReason::CancelledAfterAdmission
    );
    assert_eq!(held.intent, wed_intent);
    assert_eq!(
        wed_inbox.lookup(&wed_intent).unwrap(),
        Some(original.clone())
    );
    let assert_waiting = |store: &mut SqliteTaskStore| {
        assert!(
            store
                .reserve_ordered_gated_consumption(
                    &thu_id,
                    &later_worker_id,
                    60_000,
                    &thu_admission,
                    &thu_intent,
                )
                .unwrap()
                .is_none()
        );
        let attempt_count: i64 = store
            .conn
            .query_row(
                "SELECT count(*) FROM attempt WHERE (run, revision, task) = (?1, ?2, ?3)",
                params![thu_id.run, thu_id.revision, thu_id.task],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(attempt_count, 0);
        for input in [&wed_input[0], &thu_input[0]] {
            assert_eq!(store.consumed_input(&scope, input).unwrap(), None);
        }
        assert_eq!(
            store.inspect_held_consumption(&wed_id).unwrap(),
            Some(held.clone())
        );
    };
    assert_waiting(&mut later_worker);
    let decision = ReconcileConsumption {
        authority,
        held: held.clone(),
        actor: key("operator"),
        reason: key("verified-delivery"),
        commit: key("wednesday-reconciled"),
        confirmation: original.clone(),
    };
    let verify_final = |request: &ReconcileConsumption| {
        request.held.hold.writes == wed_writes
            && wed_inbox.terminal(&request.held.intent).unwrap()
                == Some(InboxTerminal::Delivered(request.confirmation.clone()))
    };
    let wrong_decision = ReconcileConsumption {
        confirmation: wrong_confirmation,
        ..decision.clone()
    };
    assert!(wrong_decision.is_valid()); // same pins, wrong terminal receipt
    assert!(matches!(
        later_worker.reconcile_consumption(&wrong_decision, verify_final),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    assert_eq!(later_worker.lookup(decision.commit.as_str()).unwrap(), None);
    assert_waiting(&mut later_worker);
    assert_eq!(thu_inbox.effect_count().unwrap(), 0);

    let accepted = later_worker
        .reconcile_consumption(&decision, verify_final)
        .unwrap();
    assert_eq!(accepted.receipt.completion.fence, wed_fence);
    assert_eq!(
        later_worker.inspect_held_consumption(&wed_id).unwrap(),
        None
    );
    let history = later_worker
        .lookup_consumption_reconciliation(&wed_id)
        .unwrap()
        .unwrap();
    assert_eq!(history.original, held);
    assert_eq!(history.confirmation, original);
    assert_eq!(history.result, accepted);
    assert_eq!(wed_inbox.effect_count().unwrap(), 1);

    let thu_fence = later_worker
        .reserve_ordered_gated_consumption(
            &thu_id,
            &later_worker_id,
            60_000,
            &thu_admission,
            &thu_intent,
        )
        .unwrap()
        .unwrap();
    assert_eq!(thu_fence.epoch, 1);
    assert_ne!(thu_fence.worker_incarnation, wed_fence.worker_incarnation);
    assert!(later_worker.authorize_gated_dispatch(&thu_fence).unwrap());
    let delivered = thu_inbox.apply(&thu_intent, &thu_writes).unwrap();
    let completion = Completion {
        fence: thu_fence,
        commit: "thursday-confirmed".into(),
        status: OutcomeStatus::Succeeded,
        outcome: delivered.outcome_digest(),
    };
    let receipt = later_worker
        .complete_consumption(
            &completion,
            &thu,
            &destination_evidence(&delivered),
            |candidate| {
                (thu_inbox.lookup(&thu_intent).unwrap().as_ref() == Some(candidate))
                    .then_some(())
                    .ok_or(flow_model::Error("UNCONFIRMED"))
            },
        )
        .unwrap();
    assert_eq!(thu_inbox.effect_count().unwrap(), 1);
    drop(later_worker);

    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    assert_eq!(reader.lookup(&failed.commit).unwrap(), None);
    assert_eq!(
        reader.lookup(decision.commit.as_str()).unwrap(),
        Some(accepted.receipt)
    );
    assert_eq!(reader.lookup(&completion.commit).unwrap(), Some(receipt));
    assert_eq!(
        reader
            .consumed_input(&scope, &wed_input[0])
            .unwrap()
            .as_deref(),
        Some(decision.commit.as_str())
    );
    assert_eq!(
        reader
            .consumed_input(&scope, &thu_input[0])
            .unwrap()
            .as_deref(),
        Some(completion.commit.as_str())
    );
    assert_eq!(reader.checkpoint("orders").unwrap(), head);
}

fn destination_evidence(confirmation: &ConsumptionConfirmation) -> DestinationEvidence<'_> {
    DestinationEvidence {
        scope: confirmation.scope(),
        operation: confirmation.operation(),
        receipt_digest: confirmation.receipt_digest(),
        selection_digest: confirmation.selection_digest(),
        applied: confirmation.applied(),
        changed_rows: confirmation.changed_rows(),
    }
}

#[test]
fn exact_completed_empty_day_gates_first_delivery_and_strict_suffix() {
    use crate::destination_inbox::Inbox;
    use flow_model::native_consumption::{ProtectedConsumptionIntent, protected_admission};

    let scratch = Scratch::new("ordered-completed-empty");
    let path = scratch.path().join("coord");
    let mut store = SqliteTaskStore::initialize(&path, WS).unwrap();
    let authority = store.deployment().clone();
    let worker = store.register_worker("capture-worker").unwrap();
    // Trusted fixture schedule: explicit half-open UTC windows pinned to the
    // source schedule revision. Source sequence alone does not identify a day.
    let window = |range| blob_digest(format!("orders-utc-v1:{range}").as_bytes());
    let success = CompletedEmptyOrder {
        prior_window: window("2026-12-02/2026-12-03"),
        next_window: window("2026-12-03/2026-12-04"),
        condition: EmptyPredecessorCondition::TaskSuccess,
    };
    let required_output = CompletedEmptyOrder {
        condition: EmptyPredecessorCondition::Materialization,
        ..success.clone()
    };
    let wrong_next_day = CompletedEmptyOrder {
        next_window: window("2026-12-06/2026-12-07"),
        ..success.clone()
    };
    let scope =
        |consumer| ConsumptionScope::new(WS, consumer, "warehouse", "v1", NonZeroU64::MIN).unwrap();
    let task_scope = scope("task-success");
    let materialization_scope = scope("needs-output");
    let wrong_day_scope = scope("expects-other-day");
    let poll = |expected_revision, window| EmptyCapture {
        source: "orders".into(),
        expected_revision,
        next_cursor: blob_digest(format!("offset-{expected_revision}").as_bytes()),
        window,
        schema: blob_digest(b"orders-schema"),
    };
    let tuesday = poll(0, window("2026-12-01/2026-12-02"));
    let wednesday = poll(1, success.prior_window.clone());
    let thursday = poll(2, success.next_window.clone());
    let friday = poll(3, window("2026-12-04/2026-12-05"));
    let accept_empty = |store: &mut SqliteTaskStore, run, capture: &EmptyCapture| {
        let inv = invocation(run, capture.contract_digest().unwrap());
        store.submit(&inv).unwrap();
        let completion = claim(store, &inv, &worker, capture.outcome_digest().unwrap());
        store.complete_empty_capture(&completion, capture).unwrap()
    };
    let wrong_day = accept_empty(&mut store, "tuesday-empty", &tuesday);
    let wrong_anchor = InitialBoundary {
        revision: 1,
        commit: &wrong_day.completion.commit,
    };
    // Even a successful ordinary receipt carrying the exact outcome digest
    // does not establish source acceptance at the required coordinate.
    let ordinary = invocation("no-capture-evidence", blob_digest(b"ordinary"));
    store.submit(&ordinary).unwrap();
    let plain = claim(
        &mut store,
        &ordinary,
        &worker,
        wednesday.outcome_digest().unwrap(),
    );
    let plain_receipt = store.complete(&plain).unwrap();
    let plain_anchor = InitialBoundary {
        revision: 2,
        commit: &plain.commit,
    };
    let anchor = InitialBoundary {
        revision: 2,
        commit: "wednesday-empty",
    };
    assert_eq!(
        store
            .read_completed_empty_capture("orders", wrong_anchor, &tuesday.window)
            .unwrap(),
        Some(wrong_day.clone()),
    );
    for missing in [wrong_anchor, plain_anchor, anchor] {
        assert_eq!(
            store
                .read_completed_empty_capture("orders", missing, &success.prior_window)
                .unwrap(),
            None,
        );
        assert!(matches!(
            store.bind_ordered_scope_after_completed_empty(
                &authority,
                &task_scope,
                "orders",
                missing,
                &success,
            ),
            Err(CommandError::Rejected(Rejection::Conflict)),
        ));
    }
    assert_eq!(store.checkpoint("orders").unwrap().revision, 1);
    let empty = accept_empty(&mut store, anchor.commit, &wednesday);

    let artifacts = LocalArtifacts::initialize(scratch.path(), WS).unwrap();
    let deadline = || Instant::now() + Duration::from_secs(5);
    let accept_batch = |store: &mut SqliteTaskStore, run, capture: &EmptyCapture| {
        let slot = EmptyOutputSlot {
            coordinate: format!("asset_coordinate:{}", capture.window),
            binding: format!("asset_binding:{}", blob_digest(b"landing-orders-v1")),
            asset: "orders".into(),
        };
        let contract = MaterializedOutputContract::new(vec![slot.clone()]).unwrap();
        let bundle = ResultBundle::new(
            WS,
            ProposedOutcome::Succeeded {
                returned: None,
                checks: vec![],
                outputs: vec![OutputEvidence {
                    coordinate: slot.coordinate,
                    binding: slot.binding,
                    coverage: Coverage::Materialized(
                        artifacts.install(&b"x"[..], 1, deadline()).unwrap(),
                    ),
                }],
            },
        )
        .unwrap();
        let batch = invocation(run, contract.digest());
        store
            .submit_capture_batch(&batch, &contract, "orders", capture.expected_revision)
            .unwrap();
        let completion = claim(
            store,
            &batch,
            &worker,
            capture
                .batch_outcome_digest(&bundle.outcome_digest())
                .unwrap(),
        );
        store
            .complete_local_capture_batch(&completion, &bundle, capture, &artifacts, 1, deadline())
            .unwrap()
    };
    let captured = accept_batch(&mut store, "thursday-capture", &thursday);
    let following = accept_batch(&mut store, "friday-capture", &friday);
    let next = InitialBoundary {
        revision: 3,
        commit: &captured.completion.commit,
    };
    let suffix = CaptureOrderSuffix {
        prior: next,
        first: InitialBoundary {
            revision: 4,
            commit: &following.completion.commit,
        },
    };
    // Revisit the controls with real successor data available. The source
    // head and task-success receipt cannot substitute for its exact prior day.
    for invalid in [wrong_anchor, plain_anchor] {
        assert!(matches!(
            store.bind_ordered_scope_after_completed_empty(
                &authority,
                &task_scope,
                "orders",
                invalid,
                &success,
            ),
            Err(CommandError::Rejected(Rejection::Conflict)),
        ));
    }
    for (scope, order) in [
        (&task_scope, &success),
        (&materialization_scope, &required_output),
        (&wrong_day_scope, &wrong_next_day),
    ] {
        store
            .bind_ordered_scope_after_completed_empty(&authority, scope, "orders", anchor, order)
            .unwrap();
    }
    let input = [store.materializations(next.commit).unwrap().remove(0).id];
    let later_input = [store
        .materializations(suffix.first.commit)
        .unwrap()
        .remove(0)
        .id];
    let readers = BTreeMap::from([(thursday.schema.clone(), blob_digest(b"reader"))]);
    let key = |s| StableKey::new(s).unwrap();
    let writes_for = |cut| {
        let resource = if cut == 3 {
            "thursday-inbox"
        } else {
            "friday-inbox"
        };
        WriteSet::new(key(WS), &[WriteScope::Resource(key(resource))]).unwrap()
    };
    let definition = blob_digest(b"delivery-definition");
    let policy = success.policy_digest().unwrap();
    let materialization_policy = required_output.policy_digest().unwrap();
    let wrong_day_policy = wrong_next_day.policy_digest().unwrap();
    let request = |consumer, policy, cut, inputs| CaptureSelectionRequest {
        consumer,
        target: "warehouse",
        target_incarnation: "v1",
        generation: NonZeroU64::MIN,
        source: "orders",
        cut,
        policy,
        after: cut - 1,
        limit: 1,
        readers: &readers,
        exact_inputs: Some(inputs),
    };
    let allowed_request = request("task-success", &policy, 3, &input);
    let blocked_request = request("needs-output", &materialization_policy, 3, &input);
    let wrong_request = request("expects-other-day", &wrong_day_policy, 3, &input);
    let later_request = request("task-success", &policy, 4, &later_input);
    let blocked_later = request("needs-output", &materialization_policy, 4, &later_input);
    let wrong_later = request("expects-other-day", &wrong_day_policy, 4, &later_input);
    let submit = |store: &mut SqliteTaskStore,
                  id: &InvocationId,
                  scope: &ConsumptionScope,
                  request: &CaptureSelectionRequest,
                  boundary| {
        store.submit_ordered_gated_consumption(
            id.clone(),
            definition.clone(),
            scope,
            &ExactCaptureRequest::from_request(request).unwrap(),
            boundary,
            &writes_for(request.cut),
        )
    };
    for (scope, request) in [
        (&task_scope, &allowed_request),
        (&materialization_scope, &blocked_request),
        (&wrong_day_scope, &wrong_request),
    ] {
        let id = invocation("generic-bypass", blob_digest(b"unused")).id;
        assert!(matches!(
            submit(
                &mut store,
                &id,
                scope,
                request,
                OrderedCaptureBoundary::Initial
            ),
            Err(CommandError::Selection(flow_model::Error(
                "CAPTURE_ORDER_INITIAL_BOUNDARY_MISMATCH"
            )))
        ));
        assert!(matches!(
            submit(
                &mut store,
                &id,
                scope,
                request,
                OrderedCaptureBoundary::After(CaptureOrderSuffix {
                    prior: anchor,
                    first: next
                }),
            ),
            Err(CommandError::Selection(flow_model::Error(
                "CAPTURE_ORDER_SUFFIX_BOUNDARY_MISMATCH"
            )))
        ));
        assert!(read_invocation(&store.conn, &id).unwrap().is_none());
    }
    let invalid = invocation("wrong-empty-policy", blob_digest(b"unused")).id;
    for (scope, request, order) in [
        // Do not let a declaration swap the stored predicate.
        (&materialization_scope, &blocked_request, &success),
        // The bound digest matches, but the actual next window does not.
        (&wrong_day_scope, &wrong_request, &wrong_next_day),
    ] {
        assert!(matches!(
            submit(
                &mut store,
                &invalid,
                scope,
                request,
                OrderedCaptureBoundary::AfterCompletedEmpty { order, next },
            ),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        assert!(read_invocation(&store.conn, &invalid).unwrap().is_none());
    }
    let mut declare =
        |run, scope: &ConsumptionScope, request: &CaptureSelectionRequest, boundary| {
            let selection = store.plan_capture_inputs(request).unwrap();
            let operation = scope
                .application_digest(&request.exact_inputs.unwrap()[0])
                .unwrap();
            let id = invocation(run, blob_digest(b"unused")).id;
            submit(&mut store, &id, scope, request, boundary).unwrap();
            (
                id,
                protected_admission(&selection, &operation, writes_for(request.cut)).unwrap(),
                ProtectedConsumptionIntent::for_selection(&selection, &operation).unwrap(),
            )
        };
    let first = declare(
        "thursday-delivery",
        &task_scope,
        &allowed_request,
        OrderedCaptureBoundary::AfterCompletedEmpty {
            order: &success,
            next,
        },
    );
    let blocked = declare(
        "thursday-needs-output",
        &materialization_scope,
        &blocked_request,
        OrderedCaptureBoundary::AfterCompletedEmpty {
            order: &required_output,
            next,
        },
    );
    let later_boundary = || OrderedCaptureBoundary::After(suffix);
    let later = declare(
        "friday-delivery",
        &task_scope,
        &later_request,
        later_boundary(),
    );
    let blocked_suffix = declare(
        "friday-needs-output",
        &materialization_scope,
        &blocked_later,
        later_boundary(),
    );
    let wrong_day_suffix = declare(
        "friday-after-wrong-day",
        &wrong_day_scope,
        &wrong_later,
        later_boundary(),
    );
    drop(store);

    let mut store = SqliteTaskStore::open(&path).unwrap();
    let worker = store.register_worker("delivery-worker").unwrap();
    let reserve = |store: &mut SqliteTaskStore, (id, admission, intent): &(_, _, _)| {
        store
            .reserve_ordered_gated_consumption(id, &worker, 60_000, admission, intent)
            .unwrap()
    };
    let waits = |store: &mut SqliteTaskStore, pins: &(InvocationId, _, _)| {
        assert!(reserve(store, pins).is_none());
        assert_eq!(
            read_invocation(&store.conn, &pins.0)
                .unwrap()
                .unwrap()
                .epoch,
            0
        );
    };
    for pins in [&blocked, &later, &blocked_suffix, &wrong_day_suffix] {
        waits(&mut store, pins);
    }
    let inbox_for = |cut| {
        Inbox::initialize(
            &scratch.path().join(format!("inbox-{cut}")),
            &task_scope.digest(),
            &writes_for(cut),
        )
        .unwrap()
    };
    let mut inbox = inbox_for(3);
    let mut later_inbox = inbox_for(4);
    let start_delivery = |store: &mut SqliteTaskStore,
                          inbox: &mut Inbox,
                          pins: &(InvocationId, _, ProtectedConsumptionIntent),
                          commit: &str,
                          cut| {
        let fence = reserve(store, pins).unwrap();
        assert_eq!(fence.epoch, 1);
        assert!(store.authorize_gated_dispatch(&fence).unwrap());
        let delivered = inbox.apply(&pins.2, &writes_for(cut)).unwrap();
        let accepted = Completion {
            fence,
            commit: commit.into(),
            status: OutcomeStatus::Succeeded,
            outcome: delivered.outcome_digest(),
        };
        (accepted, delivered)
    };
    let confirm = |store: &mut SqliteTaskStore,
                   inbox: &Inbox,
                   request: &CaptureSelectionRequest,
                   intent: &ProtectedConsumptionIntent,
                   accepted: &Completion,
                   delivered: &ConsumptionConfirmation| {
        store
            .complete_consumption(
                accepted,
                request,
                &destination_evidence(delivered),
                |candidate| {
                    (inbox.lookup(intent).unwrap().as_ref() == Some(candidate))
                        .then_some(())
                        .ok_or(flow_model::Error("UNCONFIRMED"))
                },
            )
            .unwrap()
    };
    let (accepted, delivered) =
        start_delivery(&mut store, &mut inbox, &first, "thursday-confirmed", 3);
    assert_eq!(inbox.effect_count().unwrap(), 1);
    // Disjoint write scopes: only the missing native confirmation can block
    // the suffix here, even though the first destination effect has committed.
    waits(&mut store, &later);
    let receipt = confirm(
        &mut store,
        &inbox,
        &allowed_request,
        &first.2,
        &accepted,
        &delivered,
    );
    for pins in [&blocked, &blocked_suffix, &wrong_day_suffix] {
        waits(&mut store, pins);
    }
    let (later_accepted, later_delivered) =
        start_delivery(&mut store, &mut later_inbox, &later, "friday-confirmed", 4);
    let later_receipt = confirm(
        &mut store,
        &later_inbox,
        &later_request,
        &later.2,
        &later_accepted,
        &later_delivered,
    );
    assert_eq!(later_inbox.effect_count().unwrap(), 1);
    drop((inbox, later_inbox));
    drop(store);

    let mut reopened = SqliteTaskStore::open(&path).unwrap();
    for (request, accepted, delivered, receipt, intent) in [
        (&allowed_request, &accepted, &delivered, &receipt, &first.2),
        (
            &later_request,
            &later_accepted,
            &later_delivered,
            &later_receipt,
            &later.2,
        ),
    ] {
        let destination = Inbox::open_reader(
            &scratch.path().join(format!("inbox-{}", request.cut)),
            &task_scope.digest(),
            &writes_for(request.cut),
        )
        .unwrap();
        assert_eq!(
            destination.lookup(intent).unwrap().as_ref(),
            Some(delivered)
        );
        assert_eq!(destination.effect_count().unwrap(), 1);
        assert_eq!(
            reopened
                .complete_consumption(accepted, request, &destination_evidence(delivered), |_| {
                    panic!("native receipt replay must not call the verifier")
                })
                .unwrap(),
            *receipt,
        );
    }
    drop(reopened);
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    for original in [
        &wrong_day,
        &plain_receipt,
        &empty,
        &captured,
        &following,
        &receipt,
        &later_receipt,
    ] {
        assert_eq!(
            reader.lookup(&original.completion.commit).unwrap().as_ref(),
            Some(original)
        );
    }
    assert_eq!(
        reader
            .read_completed_empty_capture("orders", anchor, &success.prior_window)
            .unwrap(),
        Some(empty)
    );
    assert_eq!(
        reader
            .read_completed_empty_capture("orders", wrong_anchor, &success.prior_window)
            .unwrap(),
        None
    );
    assert_eq!(
        reader
            .read_completed_empty_capture("orders", next, &success.next_window)
            .unwrap(),
        None
    );
    for commit in [anchor.commit, wrong_anchor.commit, plain_anchor.commit] {
        assert!(reader.materializations(commit).unwrap().is_empty());
    }
    assert_eq!(
        reader.consumed_input(&task_scope, &input[0]).unwrap(),
        Some(accepted.commit.clone())
    );
    assert_eq!(
        reader.consumed_input(&task_scope, &later_input[0]).unwrap(),
        Some(later_accepted.commit)
    );
    for scope in [&materialization_scope, &wrong_day_scope] {
        for input in [&input[0], &later_input[0]] {
            assert_eq!(reader.consumed_input(scope, input).unwrap(), None);
        }
    }
    let order = AuthorizedOrder {
        namespace: WS,
        scope: &task_scope,
        source: "orders",
        cut: 4,
        policy: &policy,
        initial: Some(anchor),
        acceptance: AcceptancePolicy::StrictPerBatch,
        on_unsatisfied: UnsatisfiedAction::WaitForRepair,
    };
    let read = reader.read_capture_order_suffix(&order, suffix).unwrap();
    let exact = ExactCaptureRequest::from_request(&later_request).unwrap();
    let plan = read.plan(&order, &exact).unwrap();
    let [unit] = plan.units.as_slice() else {
        panic!("expected a strict singleton");
    };
    assert_eq!(unit.decision, Decision::PredecessorSatisfied);
    assert!(matches!(
        &unit.requirement,
        Requirement::PriorBatch { batch, evidence } if batch.commit == next.commit && evidence ==
            &[Some(flow_core::capture_order::ApplicationEvidence::Confirmed { receipt: delivered.receipt_digest() })],
    ));
}

#[test]
fn origin_read_joins_verified_positive_progress_at_fixed_cut() {
    let scratch = Scratch::new("capture-order");
    let path = scratch.path().join("coord");
    let mut writer = SqliteTaskStore::initialize(&path, WS).unwrap();
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    let worker = writer.register_worker("worker").unwrap();
    let artifacts = LocalArtifacts::initialize(scratch.path(), WS).unwrap();
    let overflow_cut = i64::from(MAX_CAPTURE_BATCH_PAGE) + 2;
    let schema = seed(&mut writer, &worker, &artifacts, overflow_cut);
    let ids = |commit| {
        reader
            .materializations(commit)
            .unwrap()
            .into_iter()
            .map(|m| m.id)
            .collect::<Vec<_>>()
    };
    let [earlier, later, late] = [ids("capture-1"), ids("capture-3"), ids("capture-4")];
    let policy = blob_digest(b"policy");
    let readers = BTreeMap::from([(schema, blob_digest(b"reader"))]);
    let request = |ids, after| CaptureSelectionRequest {
        consumer: "loader",
        target: "warehouse",
        target_incarnation: "target-v1",
        generation: NonZeroU64::MIN,
        policy: &policy,
        source: "orders",
        cut: 3,
        after,
        limit: 2,
        readers: &readers,
        exact_inputs: Some(ids),
    };
    let first = request(&earlier, 0);
    let proposal = ExactCaptureRequest::from_request(&request(&later, 2)).unwrap();
    let selection = reader.plan_capture_inputs(&first).unwrap();
    let scope =
        ConsumptionScope::new(WS, "loader", "warehouse", "target-v1", NonZeroU64::MIN).unwrap();
    let order = AuthorizedOrder {
        namespace: WS,
        scope: &scope,
        source: "orders",
        cut: 3,
        policy: &policy,
        initial: Some(InitialBoundary {
            revision: 1,
            commit: "capture-1",
        }),
        acceptance: AcceptancePolicy::StrictPerBatch,
        on_unsatisfied: UnsatisfiedAction::FailBeforeExecution,
    };
    let before = reader.read_capture_order(&order).unwrap();
    let suffix = CaptureOrderSuffix {
        prior: order.initial.unwrap(),
        first: InitialBoundary {
            revision: 3,
            commit: "capture-3",
        },
    };
    let suffix_before = reader.read_capture_order_suffix(&order, suffix).unwrap();
    assert_eq!(
        suffix_before.plan(&order, &proposal),
        before.plan(&order, &proposal)
    );
    assert!(matches!(
        suffix_before.plan(&order, &ExactCaptureRequest::from_request(&first).unwrap()),
        Err(flow_model::Error("CAPTURE_ORDER_INPUT_NOT_COVERED"))
    ));
    for bad in [
        CaptureOrderSuffix {
            prior: InitialBoundary {
                revision: 1,
                commit: "capture-4",
            },
            ..suffix
        },
        CaptureOrderSuffix {
            prior: InitialBoundary {
                revision: 2,
                commit: "capture-2",
            },
            ..suffix
        },
        CaptureOrderSuffix {
            first: InitialBoundary {
                revision: 4,
                commit: "capture-4",
            },
            ..suffix
        },
    ] {
        assert!(matches!(
            reader.read_capture_order_suffix(&AuthorizedOrder { cut: 4, ..order }, bad),
            Err(CommandError::Selection(flow_model::Error(
                "CAPTURE_ORDER_SUFFIX_BOUNDARY_MISMATCH"
            )))
        ));
    }
    assert!(
        reader
            .read_capture_order_suffix(&AuthorizedOrder { cut: 2, ..order }, suffix)
            .is_err()
    );
    assert!(
        reader
            .read_capture_order_suffix(
                &AuthorizedOrder {
                    source: "elsewhere",
                    ..order
                },
                suffix
            )
            .is_err()
    );
    assert_eq!(
        before.plan(&order, &proposal).unwrap().units[0].decision,
        Decision::Wait
    );
    assert!(matches!(
        before.plan(
            &order,
            &ExactCaptureRequest::from_request(&request(&late, 0)).unwrap()
        ),
        Err(flow_model::Error("CAPTURE_ORDER_INPUT_NOT_COVERED"))
    ));

    let operation = "load";
    let digest = blob_digest(b"confirmed-no-change");
    let evidence = DestinationEvidence {
        scope: selection.scope(),
        operation,
        selection_digest: selection.digest(),
        receipt_digest: &digest,
        applied: &earlier,
        changed_rows: 0,
    };
    let confirmation = ConsumptionConfirmation::for_selection(&selection, &evidence).unwrap();
    let mut load = invocation(
        "independent-load-run",
        contract_digest(&selection, operation).unwrap(),
    );
    load.inputs = selection.digest().into();
    let writes = WriteSet::new(
        StableKey::new(WS).unwrap(),
        &[WriteScope::Resource(StableKey::new("warehouse").unwrap())],
    )
    .unwrap();
    writer
        .submit_consumption(&load, &first, operation, &writes)
        .unwrap();
    let completion = Completion {
        fence: writer
            .claim(&load.id, &worker, 60_000)
            .unwrap()
            .unwrap()
            .fence,
        commit: "destination-confirmed".into(),
        status: OutcomeStatus::Succeeded,
        outcome: confirmation.outcome_digest(),
    };
    writer
        .complete_consumption(&completion, &first, &evidence, |_| Ok(()))
        .unwrap();

    let after = reader.read_capture_order(&order).unwrap();
    let plan = after.plan(&order, &proposal).unwrap();
    let suffix_after = reader.read_capture_order_suffix(&order, suffix).unwrap();
    assert_eq!(suffix_after.plan(&order, &proposal).unwrap(), plan);
    assert_eq!(plan.units[0].decision, Decision::PredecessorSatisfied);
    assert!(
        matches!(&plan.units[0].requirement, Requirement::PriorBatch { batch, evidence }
        if batch.commit == "capture-1" && evidence == &[Some(ApplicationEvidence::Confirmed { receipt: &digest })])
    );
    assert_eq!(
        before.plan(&order, &proposal).unwrap().units[0].decision,
        Decision::Wait
    );
    let foreign = ExactCaptureRequest::from_request(&CaptureSelectionRequest {
        target_incarnation: "target-v2",
        ..request(&later, 2)
    })
    .unwrap();
    let other =
        ConsumptionScope::new(WS, "loader", "warehouse", "target-v2", NonZeroU64::MIN).unwrap();
    let foreign_order = AuthorizedOrder {
        scope: &other,
        ..order
    };
    assert_eq!(
        reader
            .read_capture_order(&foreign_order)
            .unwrap()
            .plan(&foreign_order, &foreign)
            .unwrap()
            .units[0]
            .decision,
        Decision::Wait
    );
    assert!(matches!(
        after.plan(&foreign_order, &foreign),
        Err(flow_model::Error("CAPTURE_ORDER_BINDING_MISMATCH"))
    ));

    assert!(matches!(
        reader.read_capture_order(&AuthorizedOrder {
            cut: MAX_ORIGIN_CUT + 1,
            ..order
        }),
        Err(CommandError::Selection(flow_model::Error(
            "CAPTURE_ORDER_LIMIT"
        )))
    ));
    assert!(matches!(
        reader.read_capture_order(&AuthorizedOrder {
            cut: overflow_cut,
            ..order
        }),
        Err(CommandError::Selection(flow_model::Error(
            "CAPTURE_ORDER_LIMIT"
        )))
    ));
    let tail = CaptureOrderSuffix {
        prior: InitialBoundary {
            revision: 3,
            commit: "capture-3",
        },
        first: InitialBoundary {
            revision: 4,
            commit: "capture-4",
        },
    };
    let tail_order = AuthorizedOrder {
        cut: overflow_cut,
        ..order
    };
    let tail_request = ExactCaptureRequest::from_request(&CaptureSelectionRequest {
        cut: overflow_cut,
        ..request(&late, 3)
    })
    .unwrap();
    let read = reader.read_capture_order_suffix(&tail_order, tail).unwrap();
    let units = read.plan(&tail_order, &tail_request).unwrap().units;
    assert_eq!(units[0].decision, Decision::Wait);
    assert!(
        matches!(&units[0].requirement, Requirement::PriorBatch { batch, .. } if batch.commit == "capture-3")
    );
    assert!(matches!(
        reader.read_capture_order_suffix(&tail_order, suffix),
        Err(CommandError::Selection(flow_model::Error(
            "CAPTURE_ORDER_LIMIT"
        )))
    ));
    writer
        .conn
        .execute(
            "INSERT INTO consumed_input VALUES (?1, ?2, 'destination-confirmed')",
            params![order.scope.digest(), later[0]],
        )
        .unwrap();
    assert!(matches!(
        reader.read_capture_order(&order),
        Err(CommandError::Format)
    ));
    assert!(matches!(
        reader.read_capture_order_suffix(&order, suffix),
        Err(CommandError::Format)
    ));
    writer
        .conn
        .execute(
            "DELETE FROM consumed_input WHERE scope = ?1 AND materialization = ?2",
            params![order.scope.digest(), later[0]],
        )
        .unwrap();
    writer
        .conn
        .execute(
            "DELETE FROM source_capture WHERE source = 'orders' AND revision = 2",
            [],
        )
        .unwrap();
    assert!(
        reader
            .capture_batches("orders", 3, 0, 32)
            .unwrap()
            .next_after
            .is_none()
    );
    assert!(matches!(
        reader.read_capture_order(&order),
        Err(CommandError::Selection(flow_model::Error(
            "INCOMPLETE_CAPTURE_ORDER_HISTORY"
        )))
    ));
    assert!(matches!(
        reader.read_capture_order_suffix(&order, suffix),
        Err(CommandError::Selection(flow_model::Error(
            "INCOMPLETE_CAPTURE_ORDER_HISTORY"
        )))
    ));
    // No proof about revisions before the pinned anchor is needed or implied.
    assert!(reader.read_capture_order_suffix(&tail_order, tail).is_ok());
}
