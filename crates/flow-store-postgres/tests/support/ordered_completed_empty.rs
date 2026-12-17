//! R32-P28/W22 and the strict half of R32-P34/W26 on PostgreSQL: an exact
//! completed-empty prior day gates the first strict delivery by its configured
//! predicate, and a proposed multi-batch load cannot be one strict unit.
use super::*;
use flow_core::capture_order::{
    AcceptancePolicy, ApplicationEvidence, AuthorizedOrder, Decision, Requirement,
    UnsatisfiedAction,
};
use flow_model::protected_admission::ProtectedAdmission;
use flow_store::native_task::capture_order::{CompletedEmptyOrder, EmptyPredecessorCondition};

#[test]
#[ignore = "requires a disposable PostgreSQL database and versioned local MinIO fixture"]
fn completed_empty_day_gates_strict_delivery_by_configured_predicate() {
    let minio = Minio {
        endpoint: std::env::var("RUSTFLOW_TEST_MINIO").unwrap(),
        latest_instead: false,
        deny: false,
    };
    // The bucket may already exist in a shared fixture; versioning is idempotent.
    let _ = minio.request("PUT", &format!("/{BUCKET}"), Some(b""));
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
        incarnation: "ordered-empty-fixture".into(),
    };
    let mut admin = client();
    PostgresTasks::initialize(&mut admin, &authority).unwrap();
    let mut store = PostgresTasks::attach(client(), authority.clone()).unwrap();
    let worker = store.register_worker("capture-worker").unwrap();
    let schema = blob_digest(b"orders-schema");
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
    // Trusted schedule preparation pins explicit windows. Source sequence
    // alone does not identify a civil day.
    let window = |range: &str| blob_digest(format!("orders-utc-v1:{range}").as_bytes());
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
    let poll = |revision: i64, window: String| EmptyCapture {
        source: "orders".into(),
        expected_revision: revision - 1,
        next_cursor: blob_digest(format!("offset-{revision}").as_bytes()),
        window,
        schema: schema.clone(),
    };
    let tuesday = poll(1, window("2026-12-01/2026-12-02"));
    let wednesday = poll(2, success.prior_window.clone());
    let thursday = poll(3, success.next_window.clone());
    let friday = poll(4, window("2026-12-04/2026-12-05"));
    let accept_empty = |store: &mut PostgresTasks, run: &str, cap: &EmptyCapture| {
        let inv = invocation(run, cap.contract_digest().unwrap());
        store.submit(&inv).unwrap();
        let cmd = complete(store, &inv, cap.outcome_digest().unwrap());
        store.complete_empty_capture(&cmd, cap).unwrap()
    };
    let accept_batch = |store: &mut PostgresTasks, run: &str, cap: &EmptyCapture| {
        let inv = invocation(run, outputs.digest());
        store
            .submit_capture_batch(&inv, &outputs, "orders", cap.expected_revision)
            .unwrap();
        let cmd = complete(
            store,
            &inv,
            cap.batch_outcome_digest(&bundle.outcome_digest()).unwrap(),
        );
        store
            .complete_s3_capture_batch(
                &cmd,
                &bundle,
                cap,
                &minio,
                CONTENT.len() as u64,
                Instant::now() + Duration::from_secs(5),
            )
            .unwrap()
    };
    let scope =
        |consumer| ConsumptionScope::new(WS, consumer, "warehouse", "v1", NonZeroU64::MIN).unwrap();
    let task_scope = scope("task-success");
    let output_scope = scope("needs-output");
    let wrong_day_scope = scope("expects-other-day");
    let anchor = InitialBoundary {
        revision: 2,
        commit: "wednesday-empty",
    };
    let conflict = |result: Result<(), Error>| {
        assert!(
            matches!(result, Err(Error::Rejected(Rejection::Conflict))),
            "{result:?}"
        )
    };

    let wrong_day = accept_empty(&mut store, "tuesday-empty", &tuesday);
    // Before Wednesday is accepted, no anchor exists at revision two.
    conflict(store.bind_ordered_scope_after_completed_empty(
        &authority,
        &task_scope,
        "orders",
        anchor,
        &success,
    ));
    let empty = accept_empty(&mut store, anchor.commit, &wednesday);
    // A successful ordinary receipt carrying the same outcome digest is not
    // source acceptance at the required coordinate.
    let ordinary = invocation("no-capture-evidence", blob_digest(b"ordinary"));
    store.submit(&ordinary).unwrap();
    let plain = complete(&mut store, &ordinary, wednesday.outcome_digest().unwrap());
    let plain_receipt = store.complete(&plain).unwrap();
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
    let wrong_anchor = InitialBoundary {
        revision: 1,
        commit: "tuesday-empty",
    };
    let plain_anchor = InitialBoundary {
        revision: 2,
        commit: &plain.commit,
    };
    assert_eq!(
        store
            .read_completed_empty_capture("orders", anchor, &success.prior_window)
            .unwrap(),
        Some(empty.clone())
    );
    assert_eq!(
        store
            .read_completed_empty_capture("orders", wrong_anchor, &tuesday.window)
            .unwrap(),
        Some(wrong_day.clone())
    );
    for (pin, window) in [
        (wrong_anchor, &success.prior_window),
        (plain_anchor, &success.prior_window),
        // A nonempty acceptance is never completed-empty evidence.
        (next, &success.next_window),
    ] {
        assert_eq!(
            store
                .read_completed_empty_capture("orders", pin, window)
                .unwrap(),
            None
        );
        conflict(store.bind_ordered_scope_after_completed_empty(
            &authority,
            &task_scope,
            "orders",
            pin,
            &success,
        ));
    }
    // A nonempty-origin strict scope cannot start at the empty acceptance.
    conflict(store.bind_ordered_capture_scope(
        &authority,
        &task_scope,
        "orders",
        &success.policy_digest().unwrap(),
        anchor,
    ));
    for (scope, order) in [
        (&task_scope, &success),
        (&output_scope, &required_output),
        (&wrong_day_scope, &wrong_next_day),
    ] {
        store
            .bind_ordered_scope_after_completed_empty(&authority, scope, "orders", anchor, order)
            .unwrap();
        // Exact replay is idempotent; a different predicate cannot rebind.
        store
            .bind_ordered_scope_after_completed_empty(&authority, scope, "orders", anchor, order)
            .unwrap();
    }
    conflict(store.bind_ordered_scope_after_completed_empty(
        &authority,
        &task_scope,
        "orders",
        anchor,
        &required_output,
    ));

    let thursday_input = [store.materializations(next.commit).unwrap().remove(0).id];
    let friday_input = [store
        .materializations(suffix.first.commit)
        .unwrap()
        .remove(0)
        .id];
    let readers = BTreeMap::from([(schema.clone(), blob_digest(b"reader"))]);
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
    let output_policy = required_output.policy_digest().unwrap();
    let wrong_policy = wrong_next_day.policy_digest().unwrap();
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
    let task_thursday = request("task-success", &policy, 3, &thursday_input);
    let output_thursday = request("needs-output", &output_policy, 3, &thursday_input);
    let wrong_thursday = request("expects-other-day", &wrong_policy, 3, &thursday_input);
    let task_friday = request("task-success", &policy, 4, &friday_input);
    let output_friday = request("needs-output", &output_policy, 4, &friday_input);
    let wrong_friday = request("expects-other-day", &wrong_policy, 4, &friday_input);
    let id = |run| invocation(run, blob_digest(b"unused")).id;
    let submit = |store: &mut PostgresTasks,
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
    let bypass = id("generic-bypass");
    for (scope, request) in [
        (&task_scope, &task_thursday),
        (&output_scope, &output_thursday),
        (&wrong_day_scope, &wrong_thursday),
    ] {
        // Neither an ordinary origin nor an `After` edge naming the empty
        // acceptance as a prior nonempty batch can bypass the boundary.
        for boundary in [
            OrderedCaptureBoundary::Initial,
            OrderedCaptureBoundary::After(CaptureOrderSuffix {
                prior: anchor,
                first: next,
            }),
        ] {
            assert!(submit(&mut store, &bypass, scope, request, boundary).is_err());
        }
    }
    for (scope, request, order) in [
        // A declaration cannot swap the bound predicate.
        (&output_scope, &output_thursday, &success),
        // The digest matches, but the actual next window does not.
        (&wrong_day_scope, &wrong_thursday, &wrong_next_day),
    ] {
        assert!(matches!(
            submit(
                &mut store,
                &bypass,
                scope,
                request,
                OrderedCaptureBoundary::AfterCompletedEmpty { order, next },
            ),
            Err(Error::Rejected(Rejection::Conflict))
        ));
    }
    // R32-P34 strict half: one proposed load spanning Thursday and Friday
    // is not a strict acceptance unit, under either boundary convention.
    let both = [thursday_input[0].clone(), friday_input[0].clone()];
    let grouped = CaptureSelectionRequest {
        cut: 4,
        after: 2,
        limit: 2,
        exact_inputs: Some(&both),
        ..task_thursday
    };
    assert_eq!(
        store.plan_capture_inputs(&grouped).unwrap().batches().len(),
        2
    );
    for boundary in [
        OrderedCaptureBoundary::AfterCompletedEmpty {
            order: &success,
            next,
        },
        OrderedCaptureBoundary::Initial,
    ] {
        assert!(submit(&mut store, &bypass, &task_scope, &grouped, boundary).is_err());
    }
    let declared: i64 = admin
        .query_one(
            "SELECT count(*) FROM flow_native_v1.invocation WHERE run = $1",
            &[&bypass.run],
        )
        .unwrap()
        .get(0);
    assert_eq!(declared, 0);

    let mut declare =
        |run, scope: &ConsumptionScope, request: &CaptureSelectionRequest, boundary| {
            let id = id(run);
            submit(&mut store, &id, scope, request, boundary).unwrap();
            let selection = store.plan_capture_inputs(request).unwrap();
            let operation = scope
                .application_digest(&request.exact_inputs.unwrap()[0])
                .unwrap();
            let intent = ProtectedConsumptionIntent::for_selection(&selection, &operation).unwrap();
            let admission =
                protected_admission(&selection, &operation, writes_for(request.cut)).unwrap();
            (id, admission, intent)
        };
    let after_empty = |order| OrderedCaptureBoundary::AfterCompletedEmpty { order, next };
    let first = declare(
        "thursday-delivery",
        &task_scope,
        &task_thursday,
        after_empty(&success),
    );
    let blocked = declare(
        "thursday-needs-output",
        &output_scope,
        &output_thursday,
        after_empty(&required_output),
    );
    let later = declare(
        "friday-delivery",
        &task_scope,
        &task_friday,
        OrderedCaptureBoundary::After(suffix),
    );
    let blocked_suffix = declare(
        "friday-needs-output",
        &output_scope,
        &output_friday,
        OrderedCaptureBoundary::After(suffix),
    );
    let wrong_day_suffix = declare(
        "friday-after-wrong-day",
        &wrong_day_scope,
        &wrong_friday,
        OrderedCaptureBoundary::After(suffix),
    );
    // Exact replay of the retained declaration is accepted.
    submit(
        &mut store,
        &first.0,
        &task_scope,
        &task_thursday,
        after_empty(&success),
    )
    .unwrap();
    let matches = |store: &PostgresTasks, boundary| {
        store.matches_ordered_gated_consumption(
            &authority,
            &first.0,
            &definition,
            &task_scope,
            &ExactCaptureRequest::from_request(&task_thursday).unwrap(),
            boundary,
            next,
            &writes_for(3),
        )
    };
    assert!(matches(&store, after_empty(&success)).unwrap());
    assert!(matches(&store, OrderedCaptureBoundary::Initial).is_err());
    drop(store);

    // A different connection and worker: nothing is process-local.
    let mut store = PostgresTasks::attach(client(), authority.clone()).unwrap();
    let worker = store.register_worker("delivery-worker").unwrap();
    let reserve = |store: &mut PostgresTasks, (id, admission, intent): &(_, _, _)| {
        store
            .reserve_ordered_gated_consumption(id, &worker, 60_000, admission, intent)
            .unwrap()
    };
    let waits = |store: &mut PostgresTasks, admin: &mut Client, pins: &(InvocationId, _, _)| {
        assert!(reserve(store, pins).is_none());
        assert_eq!(attempts(admin, &pins.0), 0);
    };
    // The materialization predicate refuses with no competing reservation.
    for pins in [&blocked, &later, &blocked_suffix, &wrong_day_suffix] {
        waits(&mut store, &mut admin, pins);
    }
    let scratch =
        std::env::var_os("RUSTFLOW_TEST_ORDERED_SCRATCH").expect("private disposable directory");
    let inbox = |cut| std::path::Path::new(&scratch).join(format!("completed-empty-{cut}"));
    for cut in [3, 4] {
        Inbox::initialize(&inbox(cut), &task_scope.digest(), &writes_for(cut)).unwrap();
    }
    let deliver = |store: &mut PostgresTasks,
                   pins: &(InvocationId, ProtectedAdmission, ProtectedConsumptionIntent),
                   request: &CaptureSelectionRequest| {
        let fence = reserve(store, pins).unwrap();
        assert_eq!(fence.epoch, 1);
        let selection = store.plan_capture_inputs(request).unwrap();
        let writes = writes_for(request.cut);
        apply(
            store,
            &selection,
            &pins.2,
            &writes,
            &fence,
            &inbox(request.cut),
        );
        fence
    };
    let fence = deliver(&mut store, &first, &task_thursday);
    // Disjoint write scopes: only missing native confirmation blocks Friday,
    // even though Thursday's destination effect has committed.
    waits(&mut store, &mut admin, &later);
    let receipt = accept(
        &mut store,
        &task_thursday,
        fence,
        "thursday-confirmed",
        &first.2,
        &writes_for(3),
        &inbox(3),
    );
    for pins in [&blocked, &blocked_suffix, &wrong_day_suffix] {
        waits(&mut store, &mut admin, pins);
    }
    let fence = deliver(&mut store, &later, &task_friday);
    let later_receipt = accept(
        &mut store,
        &task_friday,
        fence,
        "friday-confirmed",
        &later.2,
        &writes_for(4),
        &inbox(4),
    );
    for pins in [&blocked, &blocked_suffix, &wrong_day_suffix] {
        waits(&mut store, &mut admin, pins);
    }
    drop(store);

    let reader = PostgresTasks::attach(client(), authority.clone()).unwrap();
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
            .consumed_input(&task_scope, &thursday_input[0])
            .unwrap()
            .as_deref(),
        Some("thursday-confirmed")
    );
    assert_eq!(
        reader
            .consumed_input(&task_scope, &friday_input[0])
            .unwrap()
            .as_deref(),
        Some("friday-confirmed")
    );
    for scope in [&output_scope, &wrong_day_scope] {
        for input in [&thursday_input[0], &friday_input[0]] {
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
    let plan = read
        .plan(
            &order,
            &ExactCaptureRequest::from_request(&task_friday).unwrap(),
        )
        .unwrap();
    let [unit] = plan.units.as_slice() else {
        panic!("expected a strict singleton");
    };
    assert_eq!(unit.decision, Decision::PredecessorSatisfied);
    let delivered = InboxRecovery::open(&inbox(3), &task_scope.digest(), writes_for(3))
        .unwrap()
        .lookup_original(&first.2, &writes_for(3))
        .unwrap();
    assert!(matches!(
        &unit.requirement,
        Requirement::PriorBatch { batch, evidence } if batch.commit == next.commit && evidence ==
            &[Some(ApplicationEvidence::Confirmed { receipt: delivered.receipt_digest() })],
    ));
}
