use super::*;
use flow_core::capture_order::InitialBoundary;
use flow_model::{
    native_consumption::{
        ConsumptionConfirmation, ConsumptionScope, DestinationEvidence, ProtectedConsumptionIntent,
        protected_admission,
    },
    native_dispatch_gate::SealDispatchGate,
    native_non_start::NonStartEligibilityRequest,
    native_selection::{CaptureSelectionRequest, ExactCaptureRequest},
    native_task::{EmptyCapture, Fence, OutcomeStatus, Receipt, Recovery},
    protected_admission::{WriteScope, WriteSet},
    result_bundle::EmptyOutputSlot,
};
use flow_runtime::{
    destination_inbox::{InboxRecovery, InboxWriter},
    protected_consumption::{DestinationLookup, HeldLookup, ProtectedDestination, lookup_held},
};
use flow_store::artifact_verification::read_configured_s3_version_into;
use flow_store::{destination_inbox::Inbox, native_task::capture_order::CaptureOrderSuffix};
use flow_store_postgres::OrderedCaptureBoundary;
use std::{collections::BTreeMap, num::NonZeroU64};

#[path = "ordered_completed_empty.rs"]
mod ordered_completed_empty;
#[path = "ordered_s3_handoff.rs"]
mod ordered_s3_handoff;

fn invocation(run: &str, output_contract: String) -> Invocation {
    Invocation {
        id: InvocationId {
            run: run.into(),
            revision: "rev".into(),
            task: "root".into(),
        },
        definition: blob_digest(b"definition"),
        inputs: blob_digest(b"inputs"),
        output_contract,
        loss_policy: LossPolicy::Hold,
    }
}

fn attempts(admin: &mut Client, id: &InvocationId) -> i64 {
    admin
        .query_one(
            "SELECT count(*) FROM flow_native_v1.attempt WHERE (run, revision, task) = ($1, $2, $3)",
            &[&id.run, &id.revision, &id.task],
        )
        .unwrap()
        .get(0)
}

fn evidence(confirmation: &ConsumptionConfirmation) -> DestinationEvidence<'_> {
    DestinationEvidence {
        scope: confirmation.scope(),
        operation: confirmation.operation(),
        selection_digest: confirmation.selection_digest(),
        receipt_digest: confirmation.receipt_digest(),
        applied: confirmation.applied(),
        changed_rows: confirmation.changed_rows(),
    }
}

#[test]
#[ignore = "requires a disposable PostgreSQL database and versioned local MinIO fixture"]
fn strict_order_checks_scoped_confirmation_and_native_write_anchors() {
    let minio = Minio {
        endpoint: std::env::var("RUSTFLOW_TEST_MINIO").unwrap(),
        latest_instead: false,
        deny: false,
    };
    assert!(
        minio
            .endpoint
            .strip_prefix("http://127.0.0.1:")
            .is_some_and(|p| p.parse::<u16>().is_ok())
    );
    minio
        .request("PUT", &format!("/{BUCKET}"), Some(b""))
        .unwrap();
    minio.request("PUT", &format!("/{BUCKET}?versioning"), Some(b"<VersioningConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Status>Enabled</Status></VersioningConfiguration>")).unwrap();
    let digest = blob_digest(CONTENT);
    let temp = ArtifactRef::s3(WS, &digest, CONTENT.len() as u64, BUCKET, "placeholder").unwrap();
    let version = minio
        .request(
            "PUT",
            &format!("/{BUCKET}/{}", temp.s3_object().unwrap().key),
            Some(CONTENT),
        )
        .unwrap()
        .returned_version_id
        .unwrap();
    let artifact = ArtifactRef::s3(WS, &digest, CONTENT.len() as u64, BUCKET, &version).unwrap();
    let authority = Deployment {
        namespace: WS.into(),
        incarnation: "ordered-fixture".into(),
    };
    let mut admin = client();
    PostgresTasks::initialize(&mut admin, &authority).unwrap();
    let mut store = PostgresTasks::attach(client(), authority.clone()).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let schema = blob_digest(b"schema");
    let slot = EmptyOutputSlot {
        coordinate: format!("asset_coordinate:{}", blob_digest(b"coordinate")),
        binding: format!("asset_binding:{}", blob_digest(b"binding")),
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
    let complete = |store: &mut PostgresTasks, inv: &Invocation, outcome| Completion {
        fence: store
            .claim(&inv.id, &worker, 60_000)
            .unwrap()
            .unwrap()
            .fence,
        commit: inv.id.run.clone(),
        status: OutcomeStatus::Succeeded,
        outcome,
    };
    for revision in 1..=4 {
        let cap = EmptyCapture {
            source: "orders".into(),
            expected_revision: revision - 1,
            next_cursor: blob_digest(format!("cursor-{revision}").as_bytes()),
            window: blob_digest(b"window"),
            schema: schema.clone(),
        };
        let key = format!("capture-{revision}");
        if revision == 2 {
            let inv = invocation(&key, cap.contract_digest().unwrap());
            store.submit(&inv).unwrap();
            let cmd = complete(&mut store, &inv, cap.outcome_digest().unwrap());
            store.complete_empty_capture(&cmd, &cap).unwrap();
        } else {
            let inv = invocation(&key, outputs.digest());
            store
                .submit_capture_batch(&inv, &outputs, "orders", revision - 1)
                .unwrap();
            let cmd = complete(
                &mut store,
                &inv,
                cap.batch_outcome_digest(&bundle.outcome_digest()).unwrap(),
            );
            store
                .complete_s3_capture_batch(
                    &cmd,
                    &bundle,
                    &cap,
                    &minio,
                    CONTENT.len() as u64,
                    Instant::now() + Duration::from_secs(5),
                )
                .unwrap();
        }
    }
    let checkpoint = store.checkpoint("orders").unwrap();
    assert_eq!(checkpoint.revision, 4);
    assert!(store.materializations("capture-2").unwrap().is_empty());
    let first_ids = [store.materializations("capture-1").unwrap().remove(0).id];
    let later_ids = [store.materializations("capture-3").unwrap().remove(0).id];
    let last_ids = [store.materializations("capture-4").unwrap().remove(0).id];
    assert_ne!(first_ids, later_ids); // same object, distinct accepted materializations
    assert_ne!(later_ids, last_ids);
    let policy = blob_digest(b"policy");
    let readers = BTreeMap::from([(schema, blob_digest(b"reader"))]);
    let request = |consumer, ids, after| CaptureSelectionRequest {
        consumer,
        target: "warehouse",
        target_incarnation: "v1",
        generation: NonZeroU64::MIN,
        policy: &policy,
        source: "orders",
        cut: 4,
        after,
        limit: 2,
        readers: &readers,
        exact_inputs: Some(ids),
    };
    let scope = ConsumptionScope::new(WS, "ordered", "warehouse", "v1", NonZeroU64::MIN).unwrap();
    let seal_scope =
        ConsumptionScope::new(WS, "seal-probe", "warehouse", "v1", NonZeroU64::MIN).unwrap();
    let key = |value| StableKey::new(value).unwrap();
    let writes = WriteSet::new(key(WS), &[WriteScope::Resource(key("inbox"))]).unwrap();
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
    // Hold the same deployment row mode taken by submit/claim. A separate
    // provisioning transaction must time out, not slip past this shared lock.
    let mut locker = admin.transaction().unwrap();
    locker
        .query_one(
            "SELECT 1 FROM flow_native_v1.deployment WHERE singleton FOR SHARE",
            &[],
        )
        .unwrap();
    let timed = std::env::var("RUSTFLOW_TEST_POSTGRES")
        .unwrap()
        .parse::<Config>()
        .unwrap()
        .options("-c lock_timeout=250 -c statement_timeout=3000")
        .connect(NoTls)
        .unwrap();
    let mut provisioner = PostgresTasks::attach(timed, authority.clone()).unwrap();
    assert!(
        matches!(provisioner.bind_ordered_capture_scope(&authority, &scope, "orders", &policy, initial),
        Err(Error::Database(e)) if e.code().is_some_and(|code| code.code() == "55P03"))
    );
    drop(provisioner);
    locker.rollback().unwrap();
    store
        .bind_ordered_capture_scope(&authority, &scope, "orders", &policy, initial)
        .unwrap();
    store
        .bind_ordered_capture_scope(&authority, &seal_scope, "orders", &policy, initial)
        .unwrap();

    let earlier = request("ordered", &first_ids, 0);
    let later = request("ordered", &later_ids, 2);
    let other = request("independent", &first_ids, 0);
    let id = |run| invocation(run, blob_digest(b"placeholder")).id;
    let definition = blob_digest(b"definition");
    let pins = |store: &PostgresTasks, req: &CaptureSelectionRequest, writes: &WriteSet| {
        let selection = store.plan_capture_inputs(req).unwrap();
        let op = selection
            .scope()
            .application_digest(&req.exact_inputs.unwrap()[0])
            .unwrap();
        let intent = ProtectedConsumptionIntent::for_selection(&selection, &op).unwrap();
        let admission = protected_admission(&selection, &op, writes.clone()).unwrap();
        (intent, admission)
    };
    let later_id = id("later-run");
    let exact = ExactCaptureRequest::from_request(&later).unwrap();
    let match_later = |store: &PostgresTasks, id: &InvocationId| {
        store.matches_ordered_gated_consumption(
            &authority,
            id,
            &definition,
            &scope,
            &exact,
            OrderedCaptureBoundary::After(edge),
            edge.first,
            &writes,
        )
    };
    assert!(!match_later(&store, &later_id).unwrap());
    let group = [first_ids[0].clone(), later_ids[0].clone()];
    let grouped = ExactCaptureRequest::from_request(&request("ordered", &group, 0)).unwrap();
    assert!(
        store
            .submit_ordered_gated_consumption(
                id("grouped"),
                definition.clone(),
                &scope,
                &grouped,
                OrderedCaptureBoundary::After(edge),
                &writes
            )
            .is_err()
    );
    assert!(
        store
            .submit_ordered_gated_consumption(
                later_id.clone(),
                definition.clone(),
                &scope,
                &exact,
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
            &exact,
            OrderedCaptureBoundary::After(edge),
            &writes,
        )
        .unwrap();
    let (intent, admission) = pins(&store, &later, &writes);
    let reserve = |store: &mut PostgresTasks| {
        store
            .reserve_ordered_gated_consumption(&later_id, &worker, 60_000, &admission, &intent)
            .unwrap()
    };
    assert!(match_later(&store, &later_id).unwrap()); // predecessor not yet confirmed
    let wrong_selector = ExactCaptureRequest::from_request(&CaptureSelectionRequest {
        limit: 3,
        ..exact.as_request()
    })
    .unwrap();
    assert_eq!(
        store
            .plan_capture_inputs(&wrong_selector.as_request())
            .unwrap()
            .digest(),
        intent.selection_digest()
    ); // same selected evidence, but not the retained selector
    let wrong_definition = blob_digest(b"other definition");
    let wrong_writes = WriteSet::new(key(WS), &[WriteScope::Resource(key("other-inbox"))]).unwrap();
    for (definition, scope, selector, boundary, first, writes) in [
        (
            &wrong_definition,
            &scope,
            &exact,
            OrderedCaptureBoundary::After(edge),
            edge.first,
            &writes,
        ),
        (
            &definition,
            &seal_scope,
            &exact,
            OrderedCaptureBoundary::After(edge),
            edge.first,
            &writes,
        ),
        (
            &definition,
            &scope,
            &wrong_selector,
            OrderedCaptureBoundary::After(edge),
            edge.first,
            &writes,
        ),
        (
            &definition,
            &scope,
            &exact,
            OrderedCaptureBoundary::After(CaptureOrderSuffix {
                prior: InitialBoundary {
                    revision: 2,
                    commit: "capture-2",
                },
                first: edge.first,
            }),
            edge.first,
            &writes,
        ),
        (
            &definition,
            &scope,
            &exact,
            OrderedCaptureBoundary::After(edge),
            initial,
            &writes,
        ),
        (
            &definition,
            &scope,
            &exact,
            OrderedCaptureBoundary::After(edge),
            edge.first,
            &wrong_writes,
        ),
    ] {
        assert!(matches!(
            store.matches_ordered_gated_consumption(
                &authority, &later_id, definition, scope, selector, boundary, first, writes,
            ),
            Err(Error::Rejected(Rejection::Conflict))
        ));
    }
    assert!(reserve(&mut store).is_none());
    assert_eq!(attempts(&mut admin, &later_id), 0);
    assert!(store.claim(&later_id, &worker, 60_000).unwrap().is_none());
    let alternate = Invocation {
        id: id("alternate"),
        definition: definition.clone(),
        inputs: intent.selection_digest().into(),
        output_contract: intent.contract_digest(),
        loss_policy: LossPolicy::Hold,
    };
    store
        .submit_gated_consumption(&alternate, &later, intent.operation(), &writes)
        .unwrap();
    assert!(matches!(
        match_later(&store, &alternate.id),
        Err(Error::Rejected(Rejection::Conflict))
    )); // same invocation pins apart from ID, but no ordered recipe
    assert!(
        store
            .reserve_gated_consumption(&alternate.id, &worker, 60_000, &admission, &intent)
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .reserve_gated_consumption(&later_id, &worker, 60_000, &admission, &intent)
            .unwrap()
            .is_none()
    );
    let legacy = Invocation {
        id: id("legacy"),
        ..alternate.clone()
    };
    store
        .submit_consumption(&legacy, &later, intent.operation(), &writes)
        .unwrap();
    assert!(store.claim(&legacy.id, &worker, 60_000).unwrap().is_none());
    let another_scope =
        ConsumptionScope::new(WS, "new", "warehouse", "v1", NonZeroU64::MIN).unwrap();
    assert!(matches!(
        store.bind_ordered_capture_scope(&authority, &another_scope, "orders", &policy, initial),
        Err(Error::Rejected(Rejection::Conflict))
    ));

    let scratch =
        std::env::var_os("RUSTFLOW_TEST_ORDERED_SCRATCH").expect("private disposable directory");
    let ordered_path = std::path::Path::new(&scratch).join("ordered");
    let other_path = std::path::Path::new(&scratch).join("independent");
    let other_scope =
        ConsumptionScope::new(WS, "independent", "warehouse", "v1", NonZeroU64::MIN).unwrap();
    Inbox::initialize(&ordered_path, &scope.digest(), &writes).unwrap();
    Inbox::initialize(&other_path, &other_scope.digest(), &writes).unwrap();
    let effect_count = || {
        Inbox::open_reader(&ordered_path, &scope.digest(), &writes)
            .unwrap()
            .effect_count()
            .unwrap()
    };
    let stage = |store: &PostgresTasks, request: &CaptureSelectionRequest| {
        let selected = store.plan_capture_inputs(request).unwrap();
        let [batch] = selected.batches() else {
            panic!("expected exact singleton batch");
        };
        let [input] = batch.batch.materializations.as_slice() else {
            panic!("expected exact singleton input");
        };
        read_configured_s3_version_into(
            &minio,
            &input.artifact,
            CONTENT.len() as u64,
            Instant::now() + Duration::from_secs(5),
            std::io::sink(),
        )
        .unwrap();
        selected
    };
    let (other_intent, other_admission) = pins(&store, &other, &writes);
    let independent = Invocation {
        id: id("independent"),
        inputs: other_intent.selection_digest().into(),
        output_contract: other_intent.contract_digest(),
        ..alternate.clone()
    };
    store
        .submit_gated_consumption(&independent, &other, other_intent.operation(), &writes)
        .unwrap();
    let selected = stage(&store, &other);
    let fence = store
        .reserve_gated_consumption(
            &independent.id,
            &worker,
            60_000,
            &other_admission,
            &other_intent,
        )
        .unwrap()
        .unwrap();
    apply(
        &mut store,
        &selected,
        &other_intent,
        &writes,
        &fence,
        &other_path,
    );
    accept(
        &mut store,
        &other,
        fence,
        "other-confirmation",
        &other_intent,
        &writes,
        &other_path,
    );
    assert!(reserve(&mut store).is_none());
    assert_eq!(effect_count(), 0);
    let earlier_id = id("earlier-run");
    store
        .submit_ordered_gated_consumption(
            earlier_id.clone(),
            definition.clone(),
            &scope,
            &ExactCaptureRequest::from_request(&earlier).unwrap(),
            OrderedCaptureBoundary::Initial,
            &writes,
        )
        .unwrap();
    let (first_intent, first_admission) = pins(&store, &earlier, &writes);
    let selected = stage(&store, &earlier);
    let fence = store
        .reserve_ordered_gated_consumption(
            &earlier_id,
            &worker,
            60_000,
            &first_admission,
            &first_intent,
        )
        .unwrap()
        .unwrap();
    apply(
        &mut store,
        &selected,
        &first_intent,
        &writes,
        &fence,
        &ordered_path,
    );
    accept(
        &mut store,
        &earlier,
        fence,
        "first-confirmation",
        &first_intent,
        &writes,
        &ordered_path,
    );
    let blocker = invocation("write-blocker", blob_digest(b"out"));
    store.submit_scoped(&blocker, &writes).unwrap();
    let finish = complete(&mut store, &blocker, blob_digest(b"done"));
    assert!(reserve(&mut store).is_none());
    store.complete(&finish).unwrap();
    assert!(
        store
            .reserve_gated_consumption(&alternate.id, &worker, 60_000, &admission, &intent)
            .unwrap()
            .is_none()
    );
    let selected = stage(&store, &later);
    let fence = reserve(&mut store).unwrap();
    assert_eq!(fence.epoch, 1);
    let delivered = apply(
        &mut store,
        &selected,
        &intent,
        &writes,
        &fence,
        &ordered_path,
    );
    let receipt = accept(
        &mut store,
        &later,
        fence.clone(),
        "later-confirmation",
        &intent,
        &writes,
        &ordered_path,
    );
    assert_eq!(effect_count(), 2);
    drop(store);
    let read_only = std::env::var("RUSTFLOW_TEST_POSTGRES")
        .unwrap()
        .parse::<Config>()
        .unwrap()
        .options("-c default_transaction_read_only=on")
        .connect(NoTls)
        .unwrap();
    let reader = PostgresTasks::attach(read_only, authority.clone()).unwrap();
    assert!(match_later(&reader, &later_id).unwrap());
    assert_eq!(attempts(&mut admin, &later_id), 1);
    assert_eq!(effect_count(), 2);
    let mut store = PostgresTasks::attach(client(), authority.clone()).unwrap();
    // Restart and read the original receipt using only exact native progress.
    let commit = store
        .consumed_input(&scope, &later_ids[0])
        .unwrap()
        .unwrap();
    assert_eq!(commit, receipt.completion.commit);
    assert_eq!(store.lookup(&commit).unwrap(), Some(receipt.clone()));
    assert_eq!(receipt.completion.fence, fence);
    // Exact acceptance replay must not reopen the destination or reverify it.
    assert_eq!(
        store
            .complete_consumption(&receipt.completion, &later, &evidence(&delivered), |_| {
                panic!("accepted replay must not verify the destination")
            })
            .unwrap(),
        receipt
    );
    assert!(reserve(&mut store).is_none());
    assert_eq!(attempts(&mut admin, &later_id), 1);
    assert_eq!(effect_count(), 2);

    let lost = request("ordered", &last_ids, 3);
    let lost_exact = ExactCaptureRequest::from_request(&lost).unwrap();
    let lost_id = id("lost-run");
    let duplicate_id = id("lost-alternate-run");
    let last = InitialBoundary {
        revision: 4,
        commit: "capture-4",
    };
    let lost_edge = CaptureOrderSuffix {
        prior: edge.first,
        first: last,
    };
    assert!(
        store
            .submit_ordered_gated_consumption(
                lost_id.clone(),
                definition.clone(),
                &scope,
                &lost_exact,
                OrderedCaptureBoundary::After(CaptureOrderSuffix {
                    prior: initial,
                    first: last
                }),
                &writes,
            )
            .is_err() // real but non-adjacent predecessor
    );
    for id in [&lost_id, &duplicate_id] {
        store
            .submit_ordered_gated_consumption(
                id.clone(),
                definition.clone(),
                &scope,
                &lost_exact,
                OrderedCaptureBoundary::After(lost_edge),
                &writes,
            )
            .unwrap();
    }
    let (lost_intent, lost_admission) = pins(&store, &lost, &writes);
    let reserve_lost = |store: &mut PostgresTasks, id: &InvocationId| {
        store
            .reserve_ordered_gated_consumption(id, &worker, 60_000, &lost_admission, &lost_intent)
            .unwrap()
    };
    let selected = stage(&store, &lost);
    let fence = reserve_lost(&mut store, &lost_id).unwrap();
    assert_eq!(fence.epoch, 1);
    let delivered = apply(
        &mut store,
        &selected,
        &lost_intent,
        &writes,
        &fence,
        &ordered_path,
    );
    assert_eq!(effect_count(), 3);
    // Lose the worker after the destination commits, before native acceptance.
    // Move the disposable fixture lease only; let native recovery create the hold.
    drop(store);
    assert_eq!(
        admin
            .execute(
                "UPDATE flow_native_v1.attempt SET deadline_ms = 0 WHERE id = $1",
                &[&fence.attempt]
            )
            .unwrap(),
        1
    );
    let mut store = PostgresTasks::attach(client(), authority.clone()).unwrap();
    assert_eq!(store.recover_expired(&lost_id).unwrap(), Recovery::Held);
    let hold = store.inspect_hold(&lost_id).unwrap().unwrap();
    assert_eq!(hold.summary.attempt, fence.attempt);
    assert_eq!(hold.summary.epoch, fence.epoch);
    for _ in 0..2 {
        assert!(
            reader
                .matches_ordered_gated_consumption(
                    &authority,
                    &lost_id,
                    &definition,
                    &scope,
                    &lost_exact,
                    OrderedCaptureBoundary::After(lost_edge),
                    last,
                    &writes,
                )
                .unwrap()
        );
    }
    let mut recovery = InboxRecovery::open(&ordered_path, &scope.digest(), writes.clone()).unwrap();
    assert!(
        store
            .consumed_input(&scope, &last_ids[0])
            .unwrap()
            .is_none()
    );
    let observed = lookup_held(&store, &mut recovery, &lost_id).unwrap();
    assert!(matches!(&observed,
        HeldLookup::Confirmed { held, confirmation }
            if held.hold == hold && held.intent == lost_intent && **confirmation == delivered
    ));
    let mut recovery = InboxRecovery::open(&ordered_path, &scope.digest(), writes.clone()).unwrap();
    assert_eq!(
        lookup_held(&store, &mut recovery, &lost_id).unwrap(),
        observed
    );
    assert!(reserve_lost(&mut store, &lost_id).is_none());
    assert!(reserve_lost(&mut store, &duplicate_id).is_none());
    assert_eq!(attempts(&mut admin, &lost_id), 1);
    assert_eq!(attempts(&mut admin, &duplicate_id), 0);
    assert_eq!(
        store.cancel(&duplicate_id).unwrap(),
        Cancellation::CancelledBeforeDispatch
    );
    assert!(
        store
            .consumed_input(&scope, &last_ids[0])
            .unwrap()
            .is_none()
    );
    assert_eq!(store.inspect_hold(&lost_id).unwrap(), Some(hold));
    assert_eq!(store.checkpoint("orders").unwrap(), checkpoint);
    assert_eq!(effect_count(), 3);

    // Keep the original sealed non-start transfer refusal on an independent
    // ordered scope and write anchor; the live loss hold must remain intact.
    let seal_writes = WriteSet::new(key(WS), &[WriteScope::Resource(key("seal-probe"))]).unwrap();
    let seal_request = request("seal-probe", &first_ids, 0);
    let seal_exact = ExactCaptureRequest::from_request(&seal_request).unwrap();
    let sealed_id = id("sealed");
    let replacement_id = id("sealed-replacement");
    for id in [&sealed_id, &replacement_id] {
        store
            .submit_ordered_gated_consumption(
                id.clone(),
                definition.clone(),
                &seal_scope,
                &seal_exact,
                OrderedCaptureBoundary::Initial,
                &seal_writes,
            )
            .unwrap();
    }
    assert!(
        reader
            .matches_ordered_gated_consumption(
                &authority,
                &sealed_id,
                &definition,
                &seal_scope,
                &seal_exact,
                OrderedCaptureBoundary::Initial,
                initial,
                &seal_writes,
            )
            .unwrap()
    );
    assert_eq!(attempts(&mut admin, &sealed_id), 0);
    let (seal_intent, seal_admission) = pins(&store, &seal_request, &seal_writes);
    assert!(
        store
            .reserve_ordered_gated_consumption(
                &sealed_id,
                &worker,
                60_000,
                &seal_admission,
                &seal_intent
            )
            .unwrap()
            .is_some()
    );
    store.cancel(&sealed_id).unwrap();
    let hold = store.inspect_hold(&sealed_id).unwrap().unwrap();
    store
        .seal_dispatch_without_authorization(&SealDispatchGate {
            authority: authority.clone(),
            hold: hold.clone(),
            actor: key("operator"),
            reason: key("not-started"),
        })
        .unwrap();
    let transfer = NonStartEligibilityRequest {
        authority: authority.clone(),
        original: sealed_id,
        replacement: replacement_id,
        attempt: key(&hold.summary.attempt),
        hold_generation: hold.summary.generation,
        actor: key("operator"),
        reason: key("replace"),
    };
    assert!(matches!(
        store.record_non_start_eligibility(&transfer),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        PostgresTasks::stage_restore(&mut admin, &authority),
        Err(Error::UnsupportedFormat)
    ));
}

// The shared ordered reservation is public on the native store, but the
// runtime's reservation-injecting ordered dispatch is crate-private. Join
// the already-tested pieces here without using the unordered/replacement routes.
fn apply(
    store: &mut PostgresTasks,
    selection: &flow_model::native_selection::CaptureSelection,
    intent: &ProtectedConsumptionIntent,
    writes: &WriteSet,
    fence: &Fence,
    path: &std::path::Path,
) -> ConsumptionConfirmation {
    assert!(store.authorize_gated_dispatch(fence).unwrap());
    let mut writer = InboxWriter::open(path, &intent.scope_digest(), writes.clone()).unwrap();
    writer.apply_once(intent, selection, writes).unwrap()
}

fn accept(
    store: &mut PostgresTasks,
    request: &CaptureSelectionRequest<'_>,
    fence: Fence,
    commit: &str,
    intent: &ProtectedConsumptionIntent,
    writes: &WriteSet,
    path: &std::path::Path,
) -> Receipt {
    let mut reader = InboxRecovery::open(path, &intent.scope_digest(), writes.clone()).unwrap();
    let confirmation = reader.lookup_original(intent, writes).unwrap();
    store
        .complete_consumption(
            &Completion {
                fence,
                commit: commit.into(),
                status: OutcomeStatus::Succeeded,
                outcome: confirmation.outcome_digest(),
            },
            request,
            &evidence(&confirmation),
            |expected| reader.verify_confirmation(expected),
        )
        .unwrap()
}
