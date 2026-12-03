use super::*;
use flow_core::capture_order::InitialBoundary;
use flow_model::{
    native_consumption::{
        ConsumptionScope, DestinationEvidence, ProtectedConsumptionIntent, protected_admission,
    },
    native_dispatch_gate::SealDispatchGate,
    native_non_start::NonStartEligibilityRequest,
    native_selection::{CaptureSelectionRequest, ExactCaptureRequest},
    native_task::EmptyCapture,
    protected_admission::{WriteScope, WriteSet},
    result_bundle::EmptyOutputSlot,
};
use flow_store::{destination_inbox::Inbox, native_task::capture_order::CaptureOrderSuffix};
use flow_store_postgres::OrderedCaptureBoundary;
use std::{collections::BTreeMap, num::NonZeroU64};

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
        status: flow_model::native_task::OutcomeStatus::Succeeded,
        outcome,
    };
    for revision in 1..=3 {
        let cap = EmptyCapture {
            source: "orders".into(),
            expected_revision: revision - 1,
            next_cursor: blob_digest(b"cursor"),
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
    let first_ids = [store.materializations("capture-1").unwrap().remove(0).id];
    let later_ids = [store.materializations("capture-3").unwrap().remove(0).id];
    let policy = blob_digest(b"policy");
    let readers = BTreeMap::from([(schema, blob_digest(b"reader"))]);
    let request = |consumer, ids, after| CaptureSelectionRequest {
        consumer,
        target: "warehouse",
        target_incarnation: "v1",
        generation: NonZeroU64::MIN,
        policy: &policy,
        source: "orders",
        cut: 3,
        after,
        limit: 2,
        readers: &readers,
        exact_inputs: Some(ids),
    };
    let scope = ConsumptionScope::new(WS, "ordered", "warehouse", "v1", NonZeroU64::MIN).unwrap();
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
    locker.rollback().unwrap();
    store
        .bind_ordered_capture_scope(&authority, &scope, "orders", &policy, initial)
        .unwrap();

    let earlier = request("ordered", &first_ids, 0);
    let later = request("ordered", &later_ids, 2);
    let other = request("independent", &first_ids, 0);
    let id = |run| invocation(run, blob_digest(b"placeholder")).id;
    let definition = blob_digest(b"definition");
    let pins = |store: &PostgresTasks, req: &CaptureSelectionRequest| {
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
    let (intent, admission) = pins(&store, &later);
    let reserve = |store: &mut PostgresTasks| {
        store
            .reserve_ordered_gated_consumption(&later_id, &worker, 60_000, &admission, &intent)
            .unwrap()
    };
    assert!(reserve(&mut store).is_none());
    assert_eq!(
        admin
            .query_one(
                "SELECT count(*) FROM flow_native_v1.attempt WHERE run = 'later-run'",
                &[]
            )
            .unwrap()
            .get::<_, i64>(0),
        0
    );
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

    let folder =
        std::env::var_os("RUSTFLOW_TEST_ORDERED_SCRATCH").expect("private disposable directory");
    let consume = |store: &mut PostgresTasks,
                   request: &CaptureSelectionRequest,
                   intent: &ProtectedConsumptionIntent,
                   fence,
                   name: &str| {
        assert!(store.authorize_gated_dispatch(&fence).unwrap());
        let path = std::path::Path::new(&folder).join(name);
        let mut inbox = Inbox::initialize(&path, &intent.scope_digest(), &writes).unwrap();
        let confirmation = inbox.apply(intent, &writes).unwrap();
        let evidence = DestinationEvidence {
            scope: intent.scope(),
            operation: intent.operation(),
            selection_digest: intent.selection_digest(),
            receipt_digest: confirmation.receipt_digest(),
            applied: intent.inputs(),
            changed_rows: confirmation.changed_rows(),
        };
        store
            .complete_consumption(
                &Completion {
                    fence,
                    commit: name.into(),
                    status: flow_model::native_task::OutcomeStatus::Succeeded,
                    outcome: confirmation.outcome_digest(),
                },
                request,
                &evidence,
                |expected| {
                    if inbox.lookup(intent).unwrap().as_ref() == Some(expected) {
                        Ok(())
                    } else {
                        Err(ArtifactError("UNVERIFIED_INBOX"))
                    }
                },
            )
            .unwrap();
    };
    let (other_intent, other_admission) = pins(&store, &other);
    let independent = Invocation {
        id: id("independent"),
        inputs: other_intent.selection_digest().into(),
        output_contract: other_intent.contract_digest(),
        ..alternate.clone()
    };
    store
        .submit_gated_consumption(&independent, &other, other_intent.operation(), &writes)
        .unwrap();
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
    consume(
        &mut store,
        &other,
        &other_intent,
        fence,
        "other-confirmation",
    );
    assert!(reserve(&mut store).is_none());
    let earlier_id = id("earlier-run");
    store
        .submit_ordered_gated_consumption(
            earlier_id.clone(),
            definition,
            &scope,
            &ExactCaptureRequest::from_request(&earlier).unwrap(),
            OrderedCaptureBoundary::Initial,
            &writes,
        )
        .unwrap();
    let (first_intent, first_admission) = pins(&store, &earlier);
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
    consume(
        &mut store,
        &earlier,
        &first_intent,
        fence,
        "first-confirmation",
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
    let fence = reserve(&mut store).unwrap();
    assert_eq!(fence.epoch, 1);
    store.cancel(&later_id).unwrap();
    let hold = store.inspect_hold(&later_id).unwrap().unwrap();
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
        original: later_id.clone(),
        replacement: alternate.id,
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
