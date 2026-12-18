//! Native PostgreSQL grouped ordered scopes (R32-P34/W26, R32-P33/W25).
//!
//! An explicitly bound `AtomicGroupInSourceOrder` scope admits one contiguous
//! source-order group that checks only its external predecessor. A strict
//! scope refuses the same group as one invocation and a scope never switches
//! contracts. While the first group is unexecuted and then held after its
//! destination commit, later and overlapping groups stay at epoch zero across
//! a fresh connection; no member counts as a predecessor until exact
//! original-group reconciliation. Members keep their per-input application
//! keys, so an admitted member cannot be regrouped under a fresh target
//! incarnation, group or operation.
//!
//! Run each test on its own fresh disposable PostgreSQL database.

use std::{
    collections::BTreeMap,
    num::NonZeroU64,
    time::{Duration, Instant},
};

use flow_core::capture_order::{
    AcceptancePolicy, AuthorizedOrder, Decision, InitialBoundary, UnsatisfiedAction,
};
use flow_model::{
    artifact_ref::ArtifactRef,
    identity::blob_digest,
    native_consumption::{
        ConsumptionConfirmation, ConsumptionScope, DestinationEvidence,
        ProtectedConsumptionHistory, ProtectedConsumptionIntent,
        ProtectedConsumptionReconciliation, ReconcileConsumption,
    },
    native_selection::{CaptureSelectionRequest, ExactCaptureRequest},
    native_task::{
        Cancellation, Completion, Deployment, EmptyCapture, Invocation, InvocationId, LossPolicy,
        OutcomeStatus, TaskCommands,
    },
    protected_admission::{StableKey, WriteScope, WriteSet},
    result_bundle::{
        Coverage, EmptyOutputSlot, MaterializedOutputContract, OutputEvidence, ProposedOutcome,
        ResultBundle,
    },
};
use flow_store::{
    artifact_verification::{S3VersionRead, S3VersionReadError, S3VersionReader},
    destination_inbox::Inbox,
    native_task::{OrderedCaptureLoad, capture_order::CaptureOrderSuffix},
};
use flow_store_postgres::{
    OrderedCaptureBoundary, OrderedConsumptionPins, OrderedConsumptionStatus, PostgresTasks,
};
use postgres::{Client, Config, NoTls};

const WS: &str = "workspace:r128:0123456789abcdef0123456789abcdef";
const BUCKET: &str = "fixture-inputs";
const VERSION: &str = "fixture-v1";
const CONTENT: &[u8] = b"accepted grouped input";

// Substitute only the upstream object reader; every native decision below
// uses a real PostgreSQL server.
struct FixtureReader(String);

impl S3VersionReader for FixtureReader {
    type Body = &'static [u8];
    fn workspace(&self) -> &str {
        WS
    }
    fn bucket(&self) -> &str {
        BUCKET
    }
    fn get_version(
        &self,
        key: &str,
        version: &str,
        _: u64,
        _: Instant,
    ) -> Result<S3VersionRead<Self::Body>, S3VersionReadError> {
        assert_eq!((key, version), (self.0.as_str(), VERSION));
        Ok(S3VersionRead {
            returned_version_id: Some(VERSION.into()),
            body: CONTENT,
        })
    }
}

fn client() -> Client {
    std::env::var("RUSTFLOW_TEST_POSTGRES")
        .expect("disposable PostgreSQL fixture only")
        .parse::<Config>()
        .unwrap()
        .connect_timeout(Duration::from_secs(5))
        .options("-c statement_timeout=12000")
        .connect(NoTls)
        .unwrap()
}

fn id(run: &str) -> InvocationId {
    InvocationId {
        run: run.into(),
        revision: "rev".into(),
        task: "root".into(),
    }
}

fn key(value: &str) -> StableKey {
    StableKey::new(value).unwrap()
}

fn writes(resource: &str) -> WriteSet {
    WriteSet::new(key(WS), &[WriteScope::Resource(key(resource))]).unwrap()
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

fn epoch(admin: &mut Client, id: &InvocationId) -> Option<i64> {
    admin
        .query_opt(
            "SELECT epoch FROM flow_native_v1.invocation WHERE (run, revision, task) = ($1, $2, $3)",
            &[&id.run, &id.revision, &id.task],
        )
        .unwrap()
        .map(|row| row.get(0))
}

/// Five adjacent nonempty source acceptances, one materialization each.
fn seed(store: &mut PostgresTasks, worker: &str, schema: &str) {
    seed_with_empty(store, worker, schema, &[]);
}

/// Revisions 1..=5; the listed revisions complete empty, the rest are nonempty.
fn seed_with_empty(store: &mut PostgresTasks, worker: &str, schema: &str, empty: &[i64]) {
    let digest = blob_digest(CONTENT);
    let temp = ArtifactRef::s3(WS, &digest, CONTENT.len() as u64, BUCKET, VERSION).unwrap();
    let reader = FixtureReader(temp.s3_object().unwrap().key);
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
                coverage: Coverage::Materialized(temp),
            }],
        },
    )
    .unwrap();
    for revision in 1..=5 {
        let capture = EmptyCapture {
            source: "orders".into(),
            expected_revision: revision - 1,
            next_cursor: blob_digest(format!("cursor-{revision}").as_bytes()),
            window: blob_digest(format!("window-{revision}").as_bytes()),
            schema: schema.into(),
        };
        let invocation = Invocation {
            id: id(&format!("capture-{revision}")),
            definition: blob_digest(b"definition"),
            inputs: blob_digest(b"inputs"),
            output_contract: if empty.contains(&revision) {
                capture.contract_digest().unwrap()
            } else {
                outputs.digest()
            },
            loss_policy: LossPolicy::Hold,
        };
        if empty.contains(&revision) {
            store.submit(&invocation).unwrap();
            let fence = store
                .claim(&invocation.id, worker, 60_000)
                .unwrap()
                .unwrap()
                .fence;
            let completion = Completion {
                fence,
                commit: invocation.id.run.clone(),
                status: OutcomeStatus::Succeeded,
                outcome: capture.outcome_digest().unwrap(),
            };
            store.complete_empty_capture(&completion, &capture).unwrap();
            continue;
        }
        store
            .submit_capture_batch(&invocation, &outputs, "orders", revision - 1)
            .unwrap();
        let fence = store
            .claim(&invocation.id, worker, 60_000)
            .unwrap()
            .unwrap()
            .fence;
        let completion = Completion {
            fence,
            commit: invocation.id.run.clone(),
            status: OutcomeStatus::Succeeded,
            outcome: capture
                .batch_outcome_digest(&bundle.outcome_digest())
                .unwrap(),
        };
        store
            .complete_s3_capture_batch(
                &completion,
                &bundle,
                &capture,
                &reader,
                CONTENT.len() as u64,
                Instant::now() + Duration::from_secs(5),
            )
            .unwrap();
    }
}

#[test]
#[ignore = "requires a disposable PostgreSQL database"]
fn grouped_order_waits_across_connections_and_reconciles_only_the_original_group() {
    let authority = Deployment {
        namespace: WS.into(),
        incarnation: "grouped-order-fixture".into(),
    };
    let mut admin = client();
    PostgresTasks::initialize(&mut admin, &authority).unwrap();
    let mut store = PostgresTasks::attach(client(), authority.clone()).unwrap();
    let worker = store.register_worker("first").unwrap();
    let schema = blob_digest(b"schema");
    seed(&mut store, &worker, &schema);
    let input = |revision: i64| {
        store
            .materializations(&format!("capture-{revision}"))
            .unwrap()
            .remove(0)
            .id
    };
    let first = [input(1), input(2)];
    let next = [input(3), input(4)];
    let overlap = [first[1].clone(), next[0].clone()];
    let skipped = [first[0].clone(), next[0].clone()];
    let reversed = [first[1].clone(), first[0].clone()];
    let pin = |revision, commit| InitialBoundary { revision, commit };
    let origin = pin(1, "capture-1");
    let edge = CaptureOrderSuffix {
        prior: pin(2, "capture-2"),
        first: pin(3, "capture-3"),
    };
    let policy = blob_digest(b"source-acceptance-order");
    let readers = BTreeMap::from([(schema, blob_digest(b"reader"))]);
    let scope = |consumer, incarnation| {
        ConsumptionScope::new(WS, consumer, "warehouse", incarnation, NonZeroU64::MIN).unwrap()
    };
    let grouped = scope("group", "v1");
    let regrouped_target = scope("group", "v2");
    let strict = scope("strict", "v1");
    let competing = scope("same-resource", "v1");

    // Contracts are declared up front and are immutable per scope.
    for scope in [&strict, &competing] {
        store
            .bind_ordered_capture_scope(&authority, scope, "orders", &policy, origin)
            .unwrap();
    }
    for scope in [&grouped, &regrouped_target] {
        store
            .bind_grouped_ordered_capture_scope(&authority, scope, "orders", &policy, origin)
            .unwrap();
    }
    store
        .bind_grouped_ordered_capture_scope(&authority, &grouped, "orders", &policy, origin)
        .unwrap();
    assert!(
        store
            .bind_ordered_capture_scope(&authority, &grouped, "orders", &policy, origin)
            .is_err()
    );
    assert!(
        store
            .bind_grouped_ordered_capture_scope(&authority, &strict, "orders", &policy, origin)
            .is_err()
    );
    // The stock merge destination applies exactly one batch per operation.
    let merge = flow_store_postgres::LOCAL_ORDERS_MERGE;
    let merge = ConsumptionScope::new(WS, merge, merge, "v1", NonZeroU64::MIN).unwrap();
    assert!(matches!(
        store.bind_grouped_ordered_capture_scope(&authority, &merge, "orders", &policy, origin),
        Err(flow_store_postgres::Error::Rejected(
            flow_model::native_task::Rejection::Invalid
        ))
    ));

    let request = |consumer, incarnation, inputs| CaptureSelectionRequest {
        consumer,
        target: "warehouse",
        target_incarnation: incarnation,
        generation: NonZeroU64::MIN,
        source: "orders",
        cut: 5,
        policy: &policy,
        after: 0,
        limit: 4,
        readers: &readers,
        exact_inputs: Some(inputs),
    };
    let exact =
        |request: &CaptureSelectionRequest<'_>| ExactCaptureRequest::from_request(request).unwrap();
    let first_writes = writes("first-inbox");
    let next_writes = writes("next-inbox");
    let independent_writes = writes("independent-inbox");
    let definition = blob_digest(b"delivery");
    let submit_group = |store: &mut PostgresTasks,
                        id: &InvocationId,
                        scope: &ConsumptionScope,
                        request: &CaptureSelectionRequest<'_>,
                        boundary,
                        writes: &WriteSet| {
        store.submit_grouped_ordered_gated_consumption(OrderedCaptureLoad {
            id,
            definition: &definition,
            scope,
            exact: &exact(request),
            boundary,
            writes,
        })
    };
    let submit_strict = |store: &mut PostgresTasks,
                         id: &InvocationId,
                         scope: &ConsumptionScope,
                         request: &CaptureSelectionRequest<'_>,
                         writes: &WriteSet| {
        store.submit_ordered_gated_consumption(
            id.clone(),
            definition.clone(),
            scope,
            &exact(request),
            OrderedCaptureBoundary::Initial,
            writes,
        )
    };

    // A strict scope never admits a group as one invocation, and a grouped
    // scope never admits a strict declaration, a reordered or a skipping group.
    let wrong = id("not-declared");
    let refusals = [
        submit_strict(
            &mut store,
            &wrong,
            &strict,
            &request("strict", "v1", &first),
            &first_writes,
        )
        .is_err(),
        submit_strict(
            &mut store,
            &wrong,
            &grouped,
            &request("group", "v1", &first[..1]),
            &first_writes,
        )
        .is_err(),
        submit_group(
            &mut store,
            &wrong,
            &strict,
            &request("strict", "v1", &first),
            OrderedCaptureBoundary::Initial,
            &first_writes,
        )
        .is_err(),
        submit_group(
            &mut store,
            &wrong,
            &grouped,
            &request("group", "v1", &reversed),
            OrderedCaptureBoundary::Initial,
            &first_writes,
        )
        .is_err(),
        submit_group(
            &mut store,
            &wrong,
            &grouped,
            &request("group", "v1", &skipped),
            OrderedCaptureBoundary::Initial,
            &first_writes,
        )
        .is_err(),
    ];
    // Also as a strict suffix after an exact predecessor batch.
    let strict_suffix = store
        .submit_ordered_gated_consumption(
            wrong.clone(),
            definition.clone(),
            &strict,
            &exact(&request("strict", "v1", &next)),
            OrderedCaptureBoundary::After(edge),
            &first_writes,
        )
        .is_err();
    assert_eq!(refusals, [true; 5]);
    assert!(strict_suffix);
    assert_eq!(epoch(&mut admin, &wrong), None);

    let first_id = id("first-group");
    let next_id = id("next-group");
    let overlap_id = id("overlapping-group");
    let regroup_id = id("regrouped-target");
    let first_req = request("group", "v1", &first);
    let next_req = request("group", "v1", &next);
    let next_intent = submit_group(
        &mut store,
        &next_id,
        &grouped,
        &next_req,
        OrderedCaptureBoundary::After(edge),
        &next_writes,
    )
    .unwrap();
    let overlap_intent = submit_group(
        &mut store,
        &overlap_id,
        &grouped,
        &request("group", "v1", &overlap),
        OrderedCaptureBoundary::After(CaptureOrderSuffix {
            prior: origin,
            first: edge.prior,
        }),
        &next_writes,
    )
    .unwrap();
    let first_intent = submit_group(
        &mut store,
        &first_id,
        &grouped,
        &first_req,
        OrderedCaptureBoundary::Initial,
        &first_writes,
    )
    .unwrap();
    assert_eq!(first_intent.inputs(), &first);
    assert_ne!(first_intent.operation(), overlap_intent.operation());
    // Exact replay of the same declaration is idempotent.
    assert_eq!(
        submit_group(
            &mut store,
            &first_id,
            &grouped,
            &first_req,
            OrderedCaptureBoundary::Initial,
            &first_writes,
        )
        .unwrap(),
        first_intent
    );

    let reserve = |store: &mut PostgresTasks,
                   id: &InvocationId,
                   worker: &str,
                   intent: &ProtectedConsumptionIntent,
                   writes: &WriteSet| {
        store
            .reserve_ordered_gated_consumption(
                id,
                worker,
                60_000,
                &intent.admission(writes.clone()).unwrap(),
                intent,
            )
            .unwrap()
    };
    let waits = |store: &mut PostgresTasks, admin: &mut Client, worker: &str| {
        for (id, intent) in [(&next_id, &next_intent), (&overlap_id, &overlap_intent)] {
            assert!(reserve(store, id, worker, intent, &next_writes).is_none());
            assert_eq!(epoch(admin, id), Some(0));
        }
    };
    let order = AuthorizedOrder {
        namespace: WS,
        scope: &grouped,
        source: "orders",
        cut: 5,
        policy: &policy,
        initial: Some(origin),
        acceptance: AcceptancePolicy::AtomicGroupInSourceOrder,
        on_unsatisfied: UnsatisfiedAction::WaitForRepair,
    };
    let next_decision = |store: &PostgresTasks| {
        store
            .read_capture_order_suffix(&order, edge)
            .unwrap()
            .plan(&order, &exact(&next_req))
            .unwrap()
            .units[0]
            .decision
    };
    assert_eq!(next_decision(&store), Decision::Wait);
    assert!(
        store
            .read_capture_order(&AuthorizedOrder {
                acceptance: AcceptancePolicy::StrictPerBatch,
                ..order
            })
            .is_err(),
        "a strict read reinterpreted the grouped scope"
    );
    // Unexecuted: the first group has no attempt yet.
    waits(&mut store, &mut admin, &worker);

    let scratch = std::env::temp_dir().join(format!("grouped-order-{}", std::process::id()));
    std::fs::create_dir_all(&scratch).unwrap();
    let fence = reserve(&mut store, &first_id, &worker, &first_intent, &first_writes).unwrap();
    assert!(store.authorize_gated_dispatch(&fence).unwrap());
    assert!(!store.authorize_gated_dispatch(&fence).unwrap());
    let mut inbox =
        Inbox::initialize(&scratch.join("first"), &grouped.digest(), &first_writes).unwrap();
    let delivered = inbox.apply(&first_intent, &first_writes).unwrap();
    assert_eq!(delivered.applied(), &first);
    assert_eq!(inbox.effect_count().unwrap(), 2);
    // A receipt for only part of the group cannot confirm it.
    assert!(
        ConsumptionConfirmation::for_selection(
            &store.plan_capture_inputs(&first_req).unwrap(),
            &DestinationEvidence {
                applied: &first[..1],
                ..evidence(&delivered)
            },
        )
        .is_err()
    );
    assert_eq!(
        store.cancel(&first_id).unwrap(),
        Cancellation::HeldForRecovery
    );
    drop(store);

    // A fresh connection and worker: the held group's destination effect is
    // not a successful predecessor for any later or overlapping group.
    let mut store = PostgresTasks::attach(client(), authority.clone()).unwrap();
    let worker = store.register_worker("replacement").unwrap();
    waits(&mut store, &mut admin, &worker);
    for input in first.iter().chain(&next) {
        assert_eq!(store.consumed_input(&grouped, input).unwrap(), None);
    }
    // Regrouping admitted members under a fresh target incarnation, group,
    // operation and run is refused by their retained application keys.
    let regroup_req = request("group", "v2", &first);
    let regroup_intent = submit_group(
        &mut store,
        &regroup_id,
        &regrouped_target,
        &regroup_req,
        OrderedCaptureBoundary::Initial,
        &independent_writes,
    )
    .unwrap();
    assert_ne!(regroup_intent.operation(), first_intent.operation());
    assert!(
        reserve(
            &mut store,
            &regroup_id,
            &worker,
            &regroup_intent,
            &independent_writes
        )
        .is_none()
    );
    assert_eq!(epoch(&mut admin, &regroup_id), Some(0));

    // Independent strict work on another consumer and resource continues;
    // the same write scope stays reserved by the held group.
    let single = |store: &mut PostgresTasks, consumer, scope: &ConsumptionScope, w: &WriteSet| {
        let invocation = id(consumer);
        let request = request(consumer, "v1", &first[..1]);
        submit_strict(store, &invocation, scope, &request, w).unwrap();
        let intent = ProtectedConsumptionIntent::for_selection(
            &store.plan_capture_inputs(&request).unwrap(),
            &scope.application_digest(&first[0]).unwrap(),
        )
        .unwrap();
        (invocation, intent)
    };
    let (competing_id, competing_intent) =
        single(&mut store, "same-resource", &competing, &first_writes);
    assert!(
        reserve(
            &mut store,
            &competing_id,
            &worker,
            &competing_intent,
            &first_writes
        )
        .is_none()
    );
    let (independent_id, independent_intent) =
        single(&mut store, "strict", &strict, &independent_writes);
    let independent_fence = reserve(
        &mut store,
        &independent_id,
        &worker,
        &independent_intent,
        &independent_writes,
    )
    .unwrap();
    let apply_and_confirm = |store: &mut PostgresTasks,
                             fence,
                             intent: &ProtectedConsumptionIntent,
                             writes: &WriteSet,
                             request: &CaptureSelectionRequest<'_>,
                             commit: &str| {
        assert!(store.authorize_gated_dispatch(&fence).unwrap());
        let mut inbox =
            Inbox::initialize(&scratch.join(commit), &intent.scope_digest(), writes).unwrap();
        let delivered = inbox.apply(intent, writes).unwrap();
        store
            .complete_consumption(
                &Completion {
                    fence,
                    commit: commit.into(),
                    status: OutcomeStatus::Succeeded,
                    outcome: delivered.outcome_digest(),
                },
                request,
                &evidence(&delivered),
                |candidate| {
                    (inbox.lookup(intent).unwrap().as_ref() == Some(candidate))
                        .then_some(())
                        .ok_or(flow_model::Error("UNCONFIRMED"))
                },
            )
            .unwrap()
    };
    apply_and_confirm(
        &mut store,
        independent_fence,
        &independent_intent,
        &independent_writes,
        &request("strict", "v1", &first[..1]),
        "independent",
    );
    waits(&mut store, &mut admin, &worker);

    // Only the exact original group's verified receipt reconciles the hold.
    let held = store.inspect_held_consumption(&first_id).unwrap().unwrap();
    assert_eq!(held.hold.summary.attempt, fence.attempt);
    assert_eq!(held.intent, first_intent);
    let decision = ReconcileConsumption {
        authority: authority.clone(),
        held,
        actor: key("owner"),
        reason: key("verified-original"),
        commit: key("reconciled-group"),
        confirmation: delivered.clone(),
    };
    let wrong = ReconcileConsumption {
        confirmation: ConsumptionConfirmation::for_selection(
            &store.plan_capture_inputs(&first_req).unwrap(),
            &DestinationEvidence {
                receipt_digest: &blob_digest(b"wrong"),
                ..evidence(&delivered)
            },
        )
        .unwrap(),
        ..decision.clone()
    };
    let verify = |request: &ReconcileConsumption| {
        inbox.lookup(&request.held.intent).unwrap().as_ref() == Some(&request.confirmation)
    };
    assert!(store.reconcile_consumption(&wrong, verify).is_err());
    waits(&mut store, &mut admin, &worker);
    let receipt = store.reconcile_consumption(&decision, verify).unwrap();
    assert_eq!(receipt.receipt.completion.fence, fence);
    assert_eq!(inbox.effect_count().unwrap(), 2);
    assert_eq!(next_decision(&store), Decision::PredecessorSatisfied);
    // Reconciliation grants no repeat: overlap and the regrouped target stay refused.
    assert!(
        reserve(
            &mut store,
            &overlap_id,
            &worker,
            &overlap_intent,
            &next_writes
        )
        .is_none()
    );
    assert!(
        reserve(
            &mut store,
            &regroup_id,
            &worker,
            &regroup_intent,
            &independent_writes
        )
        .is_none()
    );
    let later = reserve(&mut store, &next_id, &worker, &next_intent, &next_writes).unwrap();
    let later = apply_and_confirm(
        &mut store,
        later,
        &next_intent,
        &next_writes,
        &next_req,
        "next-confirmed",
    );
    drop(store);

    let mut reopened = PostgresTasks::attach(client(), authority.clone()).unwrap();
    assert_eq!(
        reopened
            .reconcile_consumption(&decision, |_| panic!("replay must not call destination"))
            .unwrap(),
        receipt,
    );
    for (inputs, expected) in [(&first, &receipt.receipt), (&next, &later)] {
        for input in inputs {
            assert_eq!(
                reopened.consumed_input(&grouped, input).unwrap().as_deref(),
                Some(expected.completion.commit.as_str()),
            );
        }
    }
    // The original declaration resolves to its group receipt from a passive snapshot.
    let status = PostgresTasks::resolve_ordered_s3_status(
        &mut client(),
        &OrderedConsumptionPins {
            deployment: &authority,
            id: &next_id,
            definition: &definition,
            scope: &grouped,
            exact: &exact(&next_req),
            boundary: OrderedCaptureBoundary::After(edge),
            first: edge.first,
            writes: &next_writes,
        },
    )
    .unwrap();
    assert!(matches!(status, Some(OrderedConsumptionStatus::Accepted(found)) if found == later));
    for (id, writes) in [
        (&overlap_id, &next_writes),
        (&regroup_id, &independent_writes),
    ] {
        assert_eq!(epoch(&mut admin, id), Some(0), "{id:?} {writes:?}");
    }
    let _ = std::fs::remove_dir_all(&scratch);
}

#[test]
#[ignore = "requires a disposable PostgreSQL database"]
fn grouped_scope_after_completed_empty_gates_first_group_by_its_predicate() {
    use flow_store::native_task::capture_order::{CompletedEmptyOrder, EmptyPredecessorCondition};

    let authority = Deployment {
        namespace: WS.into(),
        incarnation: "grouped-empty-fixture".into(),
    };
    let mut admin = client();
    PostgresTasks::initialize(&mut admin, &authority).unwrap();
    let mut store = PostgresTasks::attach(client(), authority.clone()).unwrap();
    let worker = store.register_worker("first").unwrap();
    let schema = blob_digest(b"schema");
    seed_with_empty(&mut store, &worker, &schema, &[1]);
    let group = [
        store.materializations("capture-2").unwrap().remove(0).id,
        store.materializations("capture-3").unwrap().remove(0).id,
    ];
    let prior = InitialBoundary {
        revision: 1,
        commit: "capture-1",
    };
    let next = InitialBoundary {
        revision: 2,
        commit: "capture-2",
    };
    let order = |condition| CompletedEmptyOrder {
        prior_window: blob_digest(b"window-1"),
        next_window: blob_digest(b"window-2"),
        condition,
    };
    let success = order(EmptyPredecessorCondition::TaskSuccess);
    let needs_output = order(EmptyPredecessorCondition::Materialization);
    let wrong_window = CompletedEmptyOrder {
        prior_window: blob_digest(b"window-2"),
        ..success.clone()
    };
    let readers = BTreeMap::from([(schema, blob_digest(b"reader"))]);
    let scope =
        |consumer| ConsumptionScope::new(WS, consumer, "warehouse", "v1", NonZeroU64::MIN).unwrap();
    assert!(
        store
            .bind_grouped_ordered_scope_after_completed_empty(
                &authority,
                &scope("wrong-window"),
                "orders",
                prior,
                &wrong_window,
            )
            .is_err(),
        "another window's empty receipt anchored a grouped scope"
    );
    let cases = [("task-success", &success), ("needs-output", &needs_output)];
    // Provision every scope before any consumption declaration.
    for (consumer, empty) in cases {
        store
            .bind_grouped_ordered_scope_after_completed_empty(
                &authority,
                &scope(consumer),
                "orders",
                prior,
                empty,
            )
            .unwrap();
    }
    let mut results = vec![];
    for (consumer, empty) in cases {
        let scope = scope(consumer);
        let policy = empty.policy_digest().unwrap();
        let request = CaptureSelectionRequest {
            consumer,
            target: "warehouse",
            target_incarnation: "v1",
            generation: NonZeroU64::MIN,
            source: "orders",
            cut: 3,
            policy: &policy,
            after: 1,
            limit: 2,
            readers: &readers,
            exact_inputs: Some(&group),
        };
        let writes = writes(&format!("{consumer}-inbox"));
        let invocation = id(&format!("{consumer}-group"));
        let intent = store
            .submit_grouped_ordered_gated_consumption(OrderedCaptureLoad {
                id: &invocation,
                definition: &blob_digest(b"delivery"),
                scope: &scope,
                exact: &ExactCaptureRequest::from_request(&request).unwrap(),
                boundary: OrderedCaptureBoundary::AfterCompletedEmpty { order: empty, next },
                writes: &writes,
            })
            .unwrap();
        assert_eq!(intent.inputs(), &group);
        let fence = store
            .reserve_ordered_gated_consumption(
                &invocation,
                &worker,
                60_000,
                &intent.admission(writes.clone()).unwrap(),
                &intent,
            )
            .unwrap();
        results.push((fence.is_some(), epoch(&mut admin, &invocation)));
    }
    // TaskSuccess admits the first group; the materialization predicate waits.
    assert_eq!(results, [(true, Some(1)), (false, Some(0))]);
}

/// Definite ordered refusals are classified before any write: the declaring
/// transaction rolls back, so no invocation exists afterwards. A read-only
/// match is equally definite. The true predecessor is then admitted.
#[test]
#[ignore = "requires a disposable PostgreSQL database"]
fn ordered_declaration_refusals_are_classified_before_any_write() {
    use flow_core::capture_order::OrderRefusal;
    use flow_store_postgres::Error;
    let authority = Deployment {
        namespace: WS.into(),
        incarnation: "ordered-refusal-fixture".into(),
    };
    let mut admin = client();
    PostgresTasks::initialize(&mut admin, &authority).unwrap();
    let mut store = PostgresTasks::attach(client(), authority.clone()).unwrap();
    let worker = store.register_worker("first").unwrap();
    let schema = blob_digest(b"schema");
    seed(&mut store, &worker, &schema);
    let input = |revision: i64| {
        [store
            .materializations(&format!("capture-{revision}"))
            .unwrap()
            .remove(0)
            .id]
    };
    let (b1, b2, b3) = (input(1), input(2), input(3));
    let pin = |revision, commit| InitialBoundary { revision, commit };
    let (p1, p2, p3) = (
        pin(1, "capture-1"),
        pin(2, "capture-2"),
        pin(3, "capture-3"),
    );
    let policy = blob_digest(b"source-acceptance-order");
    let readers = BTreeMap::from([(schema, blob_digest(b"reader"))]);
    let scope =
        |consumer| ConsumptionScope::new(WS, consumer, "warehouse", "v1", NonZeroU64::MIN).unwrap();
    let (strict, grouped) = (scope("strict"), scope("group"));
    store
        .bind_ordered_capture_scope(&authority, &strict, "orders", &policy, p1)
        .unwrap();
    store
        .bind_grouped_ordered_capture_scope(&authority, &grouped, "orders", &policy, p1)
        .unwrap();
    let exact_limit = |consumer, inputs: &[String], cut, after, limit: usize| {
        ExactCaptureRequest::from_request(&CaptureSelectionRequest {
            consumer,
            target: "warehouse",
            target_incarnation: "v1",
            generation: NonZeroU64::MIN,
            source: "orders",
            cut,
            policy: &policy,
            after,
            limit: u32::try_from(limit).unwrap(),
            readers: &readers,
            exact_inputs: Some(inputs),
        })
        .unwrap()
    };
    let exact = |consumer, inputs: &[String], cut, after| {
        exact_limit(consumer, inputs, cut, after, inputs.len())
    };
    let (exact2, exact3) = (exact("strict", &b2, 2, 1), exact("strict", &b3, 3, 2));
    let writes = writes("inbox");
    let definition = blob_digest(b"delivery");
    for (key, request, boundary, refusal) in [
        // B3 cannot restart the scope as a new initial boundary,
        (
            "b3-initial",
            &exact3,
            OrderedCaptureBoundary::Initial,
            OrderRefusal::ScopeAlreadyInitial,
        ),
        // skip its predecessor B2,
        (
            "b3-after-b1",
            &exact3,
            OrderedCaptureBoundary::After(CaptureOrderSuffix {
                prior: p1,
                first: p3,
            }),
            OrderRefusal::PredecessorMissing,
        ),
        // or name a later batch as the prior of B2.
        (
            "b2-after-b3",
            &exact2,
            OrderedCaptureBoundary::After(CaptureOrderSuffix {
                prior: p3,
                first: p2,
            }),
            OrderRefusal::BatchOutOfOrder,
        ),
    ] {
        let result = store.submit_ordered_gated_consumption(
            id(key),
            definition.clone(),
            &strict,
            request,
            boundary,
            &writes,
        );
        assert!(
            matches!(result, Err(Error::OrderRefused(found)) if found == refusal),
            "{key}: {result:?}"
        );
        assert_eq!(epoch(&mut admin, &id(key)), None, "{key} was declared");
    }
    // A scope's contract is immutable: a group on the strict scope and a
    // strict declaration on the grouped scope are contract mismatches.
    let group = [b2[0].clone(), b3[0].clone()];
    let after_origin = OrderedCaptureBoundary::After(CaptureOrderSuffix {
        prior: p1,
        first: p2,
    });
    let on_strict = store.submit_grouped_ordered_gated_consumption(OrderedCaptureLoad {
        id: &id("group-on-strict"),
        definition: &definition,
        scope: &strict,
        exact: &exact("strict", &group, 3, 1),
        boundary: after_origin,
        writes: &writes,
    });
    assert!(
        matches!(
            on_strict,
            Err(Error::OrderRefused(OrderRefusal::ContractMismatch))
        ),
        "{on_strict:?}"
    );
    let on_grouped = store.submit_ordered_gated_consumption(
        id("strict-on-group"),
        definition.clone(),
        &grouped,
        &exact("group", &b2, 2, 1),
        OrderedCaptureBoundary::After(CaptureOrderSuffix {
            prior: p1,
            first: p2,
        }),
        &writes,
    );
    assert!(
        matches!(
            on_grouped,
            Err(Error::OrderRefused(OrderRefusal::ContractMismatch))
        ),
        "{on_grouped:?}"
    );
    // A group that skips B2 is not contiguous, even when its page covers B2.
    let skipping = store.submit_grouped_ordered_gated_consumption(OrderedCaptureLoad {
        id: &id("skipping"),
        definition: &definition,
        scope: &grouped,
        exact: &exact_limit("group", &[b1[0].clone(), b3[0].clone()], 3, 0, 3),
        boundary: OrderedCaptureBoundary::Initial,
        writes: &writes,
    });
    assert!(
        matches!(
            skipping,
            Err(Error::OrderRefused(OrderRefusal::SelectionMismatch))
        ),
        "{skipping:?}"
    );
    for key in ["group-on-strict", "strict-on-group", "skipping"] {
        assert_eq!(epoch(&mut admin, &id(key)), None, "{key} was declared");
    }
    // The true predecessor is admitted; only the order reason refused.
    let b2_after_b1 = OrderedCaptureBoundary::After(CaptureOrderSuffix {
        prior: p1,
        first: p2,
    });
    store
        .submit_ordered_gated_consumption(
            id("b2"),
            definition.clone(),
            &strict,
            &exact2,
            b2_after_b1,
            &writes,
        )
        .unwrap();
    assert_eq!(epoch(&mut admin, &id("b2")), Some(0));
    // Redeclaring declared B2 after a later batch is refused in a read-only
    // match before the retained recipe is compared.
    assert!(matches!(
        store.matches_ordered_gated_consumption(
            &authority,
            &id("b2"),
            &definition,
            &strict,
            &exact2,
            OrderedCaptureBoundary::After(CaptureOrderSuffix {
                prior: p3,
                first: p2,
            }),
            p2,
            &writes,
        ),
        Err(Error::OrderRefused(OrderRefusal::BatchOutOfOrder))
    ));
}
