use flow_core::capture_order::{
    self, AcceptancePolicy, ApplicationEvidence as Evidence, AuthorizedOrder, CompleteHistory,
    Decision, EvidenceSnapshot, HistoryStart, InitialBoundary, Requirement, UnsatisfiedAction,
};
use flow_model::{
    Error,
    artifact_ref::ArtifactRef,
    identity::blob_digest,
    native_consumption::{
        ConsumptionConfirmation, ConsumptionScope, DestinationEvidence, ProtectedConsumptionIntent,
    },
    native_selection::{
        CaptureSelection, CaptureSelectionRequest, ExactCaptureRequest, PendingCaptureSelection,
    },
    native_task::{AcceptedCaptureBatch, CaptureBatchPage, EmptyCapture},
    result_bundle::{
        Coverage, NativeMaterialization, OutputEvidence, ProposedOutcome, ResultBundle,
    },
};
use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU64,
};

const WS: &str = "workspace:r128:0123456789abcdef0123456789abcdef";
const SOURCE: &str = "daily-events";

fn batch(revision: i64, day: &str, outputs: usize) -> AcceptedCaptureBatch {
    let bundle = ResultBundle::new(
        WS,
        ProposedOutcome::Succeeded {
            returned: None,
            outputs: (0..outputs)
                .map(|n| OutputEvidence {
                    binding: format!("asset_binding:sha256:{n:064x}"),
                    coordinate: format!("asset_coordinate:sha256:{n:064x}"),
                    coverage: Coverage::Materialized(
                        ArtifactRef::local(WS, &blob_digest(day.as_bytes()), 1).unwrap(),
                    ),
                })
                .collect(),
            checks: vec![],
        },
    )
    .unwrap();
    let commit = format!("accepted-{revision}");
    let materializations = NativeMaterialization::from_accepted_bundle(&commit, &bundle);
    AcceptedCaptureBatch {
        commit,
        capture: EmptyCapture {
            source: SOURCE.into(),
            expected_revision: revision - 1,
            next_cursor: blob_digest(b"opaque cursor, not an order key"),
            window: blob_digest(day.as_bytes()),
            schema: blob_digest(b"schema"),
        },
        materializations,
    }
}

fn generation() -> NonZeroU64 {
    NonZeroU64::MIN
}

struct Fixture {
    batches: [AcceptedCaptureBatch; 3],
    scope: ConsumptionScope,
    policy: String,
    readers: BTreeMap<String, String>,
}

impl Fixture {
    fn new() -> Self {
        Self {
            // Revision 2 completed empty. Revision 4 arrives late for Tuesday.
            batches: [
                batch(1, "Monday", 2),
                batch(3, "Wednesday", 1),
                batch(4, "Tuesday", 1),
            ],
            scope: ConsumptionScope::new(WS, "load", "warehouse", "physical-1", generation())
                .unwrap(),
            policy: blob_digest(b"policy"),
            readers: BTreeMap::from([(blob_digest(b"schema"), blob_digest(b"read"))]),
        }
    }

    fn request(&self, cut: i64, after: i64) -> CaptureSelectionRequest<'_> {
        CaptureSelectionRequest {
            consumer: "load",
            target: "warehouse",
            target_incarnation: "physical-1",
            generation: generation(),
            policy: &self.policy,
            source: SOURCE,
            cut,
            after,
            limit: 4,
            readers: &self.readers,
            exact_inputs: None,
        }
    }

    fn proposal(&self, cut: i64, after: i64, batches: &[usize]) -> ExactCaptureRequest {
        ExactCaptureRequest::from_request(&CaptureSelectionRequest {
            exact_inputs: Some(
                &batches
                    .iter()
                    .flat_map(|i| &self.batches[*i].materializations)
                    .map(|item| item.id.clone())
                    .collect::<Vec<_>>(),
            ),
            ..self.request(cut, after)
        })
        .unwrap()
    }

    fn order(&self, cut: i64, acceptance: AcceptancePolicy) -> AuthorizedOrder<'_> {
        AuthorizedOrder {
            namespace: WS,
            scope: &self.scope,
            source: SOURCE,
            cut,
            policy: &self.policy,
            initial: Some(InitialBoundary {
                revision: 1,
                commit: &self.batches[0].commit,
            }),
            acceptance,
            on_unsatisfied: UnsatisfiedAction::FailBeforeExecution,
        }
    }

    fn history(&self, cut: i64) -> CompleteHistory<'_> {
        CompleteHistory {
            namespace: WS,
            source: SOURCE,
            cut,
            start: HistoryStart::SourceOrigin,
            batches: &self.batches[..if cut == 3 { 2 } else { 3 }],
        }
    }

    fn evidence<'a>(
        &'a self,
        cut: i64,
        applications: &'a BTreeMap<&'a str, Evidence<'a>>,
    ) -> EvidenceSnapshot<'a, 'a> {
        EvidenceSnapshot {
            scope: &self.scope,
            source: SOURCE,
            cut,
            applications,
        }
    }
}

fn prior<'a>(requirement: &Requirement<'a>) -> &'a AcceptedCaptureBatch {
    let Requirement::PriorBatch { batch, .. } = requirement else {
        panic!("expected prior batch")
    };
    batch
}

#[test]
fn sparse_order_uses_nonempty_acceptances_not_calendar_or_page_order() {
    use flow_core::partition::predecessor::{PredecessorRange, derive};
    use flow_model::{
        Limits,
        asset::{AssetPayload, PartitionSpace},
        calendar::PinnedCalendar,
        partition::{PinnedSpace, window::LocalGrain},
    };

    let f = Fixture::new();
    let applications = BTreeMap::new();
    let mut history = f.history(3);
    // Bounded suffix with independently verified, unfiltered left context.
    history.start = HistoryStart::After(&f.batches[0]);
    history.batches = &f.batches[1..2];
    let proposal = f.proposal(3, 2, &[1]);
    let plan = capture_order::plan(
        &f.order(3, AcceptancePolicy::StrictPerBatch),
        Some(&history),
        &proposal,
        &f.evidence(3, &applications),
    )
    .unwrap();
    assert_eq!(prior(&plan.units[0].requirement), &f.batches[0]);
    assert_eq!(plan.units[0].decision, Decision::Wait);
    let native = CaptureSelection::from_page(
        WS,
        &proposal.as_request(),
        CaptureBatchPage {
            cut_revision: 3,
            batches: vec![f.batches[1].clone()],
            next_after: None,
        },
    )
    .unwrap();
    assert_eq!(plan.proposed_selection, native.digest());

    // Equivalent Monday/Wednesday dense membership does require Tuesday.
    let limits = Limits {
        bytes: 65536,
        nodes: 4096,
        depth: 32,
        integer_digits: 64,
    };
    let record = AssetPayload::Partitions(PartitionSpace {
        axis_definitions: Default::default(),
        axes: vec!["day".into()],
        members: [0, 172800]
            .into_iter()
            .map(|day| {
                BTreeMap::from([(
                    "day".into(),
                    serde_json::json!({"tag":"int","decimal":day.to_string()}),
                )])
            })
            .collect(),
    })
    .record(limits)
    .unwrap();
    let space = PinnedSpace::from_record(&record, limits).unwrap();
    let mut tzif = b"TZif\0".to_vec();
    tzif.extend_from_slice(&[0; 15]);
    for count in [0u32, 0, 0, 0, 1, 2] {
        tzif.extend_from_slice(&count.to_be_bytes());
    }
    tzif.extend_from_slice(&[0; 6]);
    tzif.extend_from_slice(b"X\0");
    let calendar =
        PinnedCalendar::from_tzif(&tzif, -86400, 345600, limits, &mut |_| Ok(())).unwrap();
    let range = PredecessorRange::new(LocalGrain::Day, 0, 259200, 1).unwrap();
    assert!(matches!(
        derive(&space, "day", &calendar, range, limits, &mut |_| Ok(())),
        Err(Error("MISSING_PREDECESSOR_STATE"))
    ));

    // The same source cuts never fall back to chronology by window label.
    let newer = capture_order::plan(
        &f.order(4, AcceptancePolicy::StrictPerBatch),
        Some(&f.history(4)),
        &f.proposal(4, 2, &[1, 2]),
        &f.evidence(4, &applications),
    )
    .unwrap();
    assert_eq!(prior(&newer.units[0].requirement), &f.batches[0]);
    assert_eq!(prior(&newer.units[1].requirement), &f.batches[1]);
    assert_eq!(
        capture_order::plan(
            &f.order(3, AcceptancePolicy::StrictPerBatch),
            Some(&f.history(4)),
            &proposal,
            &f.evidence(3, &applications)
        ),
        Err(Error("CAPTURE_ORDER_BINDING_MISMATCH"))
    );
    assert_eq!(
        capture_order::plan(
            &f.order(3, AcceptancePolicy::StrictPerBatch),
            Some(&f.history(3)),
            &f.proposal(3, 0, &[2]),
            &f.evidence(3, &applications)
        ),
        Err(Error("CAPTURE_ORDER_INPUT_NOT_COVERED"))
    );
}

#[test]
fn strict_units_preserve_edges_while_declared_groups_only_check_external_prior() {
    let f = Fixture::new();
    let empty = BTreeMap::new();
    let history = f.history(4);
    let evidence = f.evidence(4, &empty);
    let proposal = f.proposal(4, 0, &[0, 1]);
    let strict = f.order(4, AcceptancePolicy::StrictPerBatch);
    let plan = capture_order::plan(&strict, Some(&history), &proposal, &evidence).unwrap();
    assert_eq!(plan.units[0].apply_in_order, [&f.batches[0]]);
    assert_eq!(plan.units[0].decision, Decision::PredecessorSatisfied);
    assert_eq!(plan.units[1].apply_in_order, [&f.batches[1]]);
    assert_eq!(prior(&plan.units[1].requirement), &f.batches[0]);
    assert_eq!(plan.units[1].decision, Decision::Wait);

    let group = f.order(4, AcceptancePolicy::AtomicGroupInSourceOrder);
    let plan = capture_order::plan(&group, Some(&history), &proposal, &evidence).unwrap();
    assert_eq!(plan.units.len(), 1);
    assert_eq!(plan.units[0].apply_in_order, [&f.batches[0], &f.batches[1]]);
    assert_eq!(
        plan.units[0].requirement,
        Requirement::DeclaredSourceOrigin(group.initial.unwrap())
    );
    assert_eq!(plan.units[0].decision, Decision::PredecessorSatisfied);

    let regrouped = capture_order::plan(
        &group,
        Some(&history),
        &f.proposal(4, 0, &[1, 2]),
        &evidence,
    )
    .unwrap();
    assert_eq!(regrouped.units.len(), 1);
    assert_eq!(prior(&regrouped.units[0].requirement), &f.batches[0]);
    assert_eq!(regrouped.units[0].decision, Decision::Wait);
    assert_eq!(
        capture_order::plan(
            &group,
            Some(&history),
            &f.proposal(4, 0, &[0, 2]),
            &evidence
        ),
        Err(Error("CAPTURE_ORDER_GROUP_NOT_CONTIGUOUS"))
    );
    let gapped = capture_order::plan(
        &strict,
        Some(&history),
        &f.proposal(4, 0, &[0, 2]),
        &evidence,
    )
    .unwrap();
    assert_eq!(prior(&gapped.units[1].requirement), &f.batches[1]);
    assert_eq!(gapped.units[1].decision, Decision::Wait);
    assert_eq!(
        capture_order::plan(
            &group,
            Some(&history),
            &f.proposal(4, 0, &[2, 1]),
            &evidence
        ),
        Err(Error("CAPTURE_ORDER_REQUIRES_WHOLE_BATCHES_IN_ORDER"))
    );
}

#[test]
fn consumer_reads_back_split_unit_pins_and_waits_for_exact_predecessor() {
    let f = Fixture::new();
    let history = f.history(4);
    let proposal = f.proposal(4, 0, &[0, 1]);
    let strict = f.order(4, AcceptancePolicy::StrictPerBatch);
    let empty = BTreeMap::new();
    let evidence = f.evidence(4, &empty);
    let plan = capture_order::plan(&strict, Some(&history), &proposal, &evidence).unwrap();
    let [first, second] = plan.units.as_slice() else {
        panic!("expected two separate strict units")
    };
    assert_eq!(first.decision, Decision::PredecessorSatisfied);
    assert_eq!(second.decision, Decision::Wait);
    assert_eq!(prior(&second.requirement), &f.batches[0]);

    // The passive consumer reconstructs native selection from retained request
    // bytes and the original source cut, rather than treating the proposal pin
    // or the planner's decision as receipt evidence.
    let readback = |unit: &capture_order::AcceptanceUnit<'_>, index, operation| {
        let exact =
            ExactCaptureRequest::parse_retained(&unit.exact_request().canonical_json()).unwrap();
        assert_eq!(exact, f.proposal(4, 0, &[index]));
        let selection = CaptureSelection::from_page(
            WS,
            &exact.as_request(),
            CaptureBatchPage {
                cut_revision: 4,
                batches: history.batches.to_vec(),
                next_after: None,
            },
        )
        .unwrap();
        assert_eq!(selection.batches().len(), 1);
        assert_eq!(selection.batches()[0].batch, f.batches[index]);
        let bound = unit.bind_operation(operation).unwrap();
        let retained =
            ProtectedConsumptionIntent::parse_retained(&bound.canonical_json(), WS).unwrap();
        assert_eq!(
            retained,
            ProtectedConsumptionIntent::for_selection(&selection, operation).unwrap()
        );
        assert_eq!(retained.selection_digest(), unit.selection_digest());
        assert_ne!(retained.selection_digest(), plan.proposed_selection);
        retained
    };
    let first_intent = readback(first, 0, "load-monday");
    let second_intent = readback(second, 1, "load-wednesday");
    assert_ne!(
        first_intent.selection_digest(),
        second_intent.selection_digest()
    );
    assert_ne!(first_intent.operation(), second_intent.operation());
    assert_ne!(
        first_intent.contract_digest(),
        second_intent.contract_digest()
    );

    let grouped_policy = blob_digest(b"atomic load in source order");
    let group = AuthorizedOrder {
        policy: &grouped_policy,
        ..f.order(4, AcceptancePolicy::AtomicGroupInSourceOrder)
    };
    let group_proposal = ExactCaptureRequest::from_request(&CaptureSelectionRequest {
        policy: &grouped_policy,
        ..proposal.as_request()
    })
    .unwrap();
    assert_eq!(
        capture_order::plan(&strict, Some(&history), &group_proposal, &evidence),
        Err(Error("CAPTURE_ORDER_BINDING_MISMATCH"))
    );
    let grouped = capture_order::plan(&group, Some(&history), &group_proposal, &evidence).unwrap();
    let [unit] = grouped.units.as_slice() else {
        panic!("expected one explicitly grouped unit")
    };
    assert_eq!(unit.apply_in_order, [&f.batches[0], &f.batches[1]]);
    assert_eq!(
        unit.requirement,
        Requirement::DeclaredSourceOrigin(group.initial.unwrap())
    );
    assert_eq!(unit.decision, Decision::PredecessorSatisfied);
    assert_eq!(unit.exact_request(), &group_proposal);
    assert_eq!(unit.selection_digest(), grouped.proposed_selection);
    assert_ne!(grouped.proposed_selection, plan.proposed_selection);

    // Even a matching-shaped envelope for the grouped plan cannot resolve
    // either strict unit. No grouped operation is dispatched in this fixture.
    let group_intent = unit.bind_operation("load-group").unwrap();
    let group_envelope = ConsumptionConfirmation::for_intent(
        &group_intent,
        &blob_digest(b"hypothetical grouped receipt"),
        0,
    )
    .unwrap();
    assert!(group_intent.matches_confirmation(&group_envelope));
    assert!(!first_intent.matches_confirmation(&group_envelope));
    assert!(!second_intent.matches_confirmation(&group_envelope));

    // Fixture's independently confirmed strict no-op supplies the first
    // batch's exact evidence on a new read at the same cut.
    let confirmed = ConsumptionConfirmation::for_intent(
        &first_intent,
        &blob_digest(b"verified monday no-op"),
        0,
    )
    .unwrap();
    assert!(first_intent.matches_confirmation(&confirmed));
    assert!(!second_intent.matches_confirmation(&confirmed));
    for (candidate, expected) in [
        (group_envelope, Decision::Wait),
        (confirmed, Decision::PredecessorSatisfied),
    ] {
        let confirmation =
            ConsumptionConfirmation::parse_retained(&candidate.canonical_json(), WS).unwrap();
        let applications = std::iter::once(&confirmation)
            .filter(|receipt| first_intent.matches_confirmation(receipt))
            .flat_map(|receipt| {
                receipt.applied().iter().map(|id| {
                    (
                        id.as_str(),
                        Evidence::Confirmed {
                            receipt: receipt.receipt_digest(),
                        },
                    )
                })
            })
            .collect();
        let refreshed = capture_order::plan(
            &strict,
            Some(&history),
            &proposal,
            &f.evidence(4, &applications),
        )
        .unwrap();
        assert_eq!(refreshed.units[1].decision, expected);
        assert_eq!(
            refreshed.units[1]
                .bind_operation(second_intent.operation())
                .unwrap(),
            second_intent
        );
    }
}

#[test]
fn known_unsatisfied_policy_waits_on_unknown_or_held_and_repair_is_a_new_read() {
    let f = Fixture::new();
    let proposal = f.proposal(3, 2, &[1]);
    let history = f.history(3);
    let output = |i: usize| f.batches[0].materializations[i].id.as_str();
    let failure = blob_digest(b"definitively unsatisfied");
    let receipt = blob_digest(b"accepted destination no-op receipt");
    let prior_request = f.proposal(3, 0, &[0]);
    let prior_selection = CaptureSelection::from_page(
        WS,
        &prior_request.as_request(),
        CaptureBatchPage {
            cut_revision: 3,
            batches: f.batches[..2].to_vec(),
            next_after: None,
        },
    )
    .unwrap();
    // The fixture represents an independently verified native confirmation.
    let no_op = ConsumptionConfirmation::for_selection(
        &prior_selection,
        &DestinationEvidence {
            scope: &f.scope,
            operation: "previous-run-load",
            selection_digest: prior_selection.digest(),
            receipt_digest: &receipt,
            applied: prior_request.as_request().exact_inputs.unwrap(),
            changed_rows: 0,
        },
    )
    .unwrap();
    let negative = Evidence::DefinitivelyUnsatisfied { outcome: &failure };
    let confirmed = Evidence::Confirmed {
        receipt: no_op.receipt_digest(),
    };
    for action in [
        UnsatisfiedAction::WaitForRepair,
        UnsatisfiedAction::Skip,
        UnsatisfiedAction::FailBeforeExecution,
    ] {
        let mut order = f.order(3, AcceptancePolicy::StrictPerBatch);
        order.on_unsatisfied = action;
        for (other, expected) in [
            (None, Decision::Wait),
            (Some(Evidence::PendingOrRunning), Decision::Wait),
            (Some(Evidence::Held), Decision::Wait),
            (Some(confirmed), Decision::DefinitivelyUnsatisfied(action)),
        ] {
            let applications: BTreeMap<_, _> = [(output(0), negative)]
                .into_iter()
                .chain(other.map(|state| (output(1), state)))
                .collect();
            let result = capture_order::plan(
                &order,
                Some(&history),
                &proposal,
                &f.evidence(3, &applications),
            )
            .unwrap();
            assert_eq!(result.units[0].decision, expected);
            assert!(matches!(&result.units[0].requirement,
                Requirement::PriorBatch { evidence, .. } if evidence == &[Some(negative), other]));
        }
        let applications = no_op
            .applied()
            .iter()
            .map(|id| (id.as_str(), confirmed))
            .collect();
        let repaired = capture_order::plan(
            &order,
            Some(&history),
            &proposal,
            &f.evidence(3, &applications),
        )
        .unwrap();
        assert_eq!(repaired.units[0].decision, Decision::PredecessorSatisfied);
    }
}

#[test]
fn pending_or_truncated_page_cannot_seed_a_chain() {
    let f = Fixture::new();
    let empty = BTreeMap::new();
    let evidence = f.evidence(3, &empty);
    let order = f.order(3, AcceptancePolicy::StrictPerBatch);
    let confirmed = f.batches[0]
        .materializations
        .iter()
        .map(|m| m.id.clone())
        .collect::<BTreeSet<_>>();
    let pending = PendingCaptureSelection::from_scan(
        WS,
        &f.request(3, 0),
        CaptureBatchPage {
            cut_revision: 3,
            batches: f.batches[..2].to_vec(),
            next_after: None,
        },
        &confirmed,
    )
    .unwrap();
    assert_eq!(pending.batches().len(), 1);
    assert_eq!(pending.next_after(), None);
    let proposal = f.proposal(3, 0, &[1]);
    assert_eq!(
        capture_order::plan(&order, None, &proposal, &evidence),
        Err(Error("MISSING_CAPTURE_ORDER_HISTORY"))
    );

    // Even a page mislabeled as an origin scan does not match the separately
    // declared first acceptance. Conversely complete coverage alone does not authorize origin.
    assert_eq!(
        capture_order::plan(
            &order,
            Some(&CompleteHistory {
                batches: &f.batches[1..2],
                ..f.history(3)
            }),
            &proposal,
            &evidence
        ),
        Err(Error("CAPTURE_ORDER_INITIAL_BOUNDARY_MISMATCH"))
    );
    assert_eq!(
        capture_order::plan(
            &AuthorizedOrder {
                initial: None,
                ..order
            },
            Some(&f.history(3)),
            &f.proposal(3, 0, &[0]),
            &evidence
        ),
        Err(Error("MISSING_CAPTURE_ORDER_INITIAL_BOUNDARY"))
    );
}

#[test]
fn refuses_foreign_evidence_partial_units_and_unbounded_history() {
    let f = Fixture::new();
    let order = f.order(3, AcceptancePolicy::StrictPerBatch);
    let history = f.history(3);
    let proposal = f.proposal(3, 0, &[1]);
    let empty = BTreeMap::new();
    let other = ConsumptionScope::new(WS, "load", "warehouse", "physical-2", generation()).unwrap();
    assert_eq!(
        capture_order::plan(
            &order,
            Some(&history),
            &proposal,
            &EvidenceSnapshot {
                scope: &other,
                ..f.evidence(3, &empty)
            }
        ),
        Err(Error("CAPTURE_ORDER_BINDING_MISMATCH"))
    );
    let unknown = BTreeMap::from([(f.batches[2].materializations[0].id.as_str(), Evidence::Held)]);
    assert_eq!(
        capture_order::plan(&order, Some(&history), &proposal, &f.evidence(3, &unknown)),
        Err(Error("CAPTURE_ORDER_EVIDENCE_MISMATCH"))
    );
    let partial = ExactCaptureRequest::from_request(&CaptureSelectionRequest {
        exact_inputs: Some(std::slice::from_ref(&f.batches[0].materializations[0].id)),
        ..f.request(3, 0)
    })
    .unwrap();
    assert_eq!(
        capture_order::plan(&order, Some(&history), &partial, &f.evidence(3, &empty)),
        Err(Error("CAPTURE_ORDER_REQUIRES_WHOLE_BATCHES_IN_ORDER"))
    );
    let too_many = vec![f.batches[0].clone(); capture_order::MAX_HISTORY_BATCHES + 1];
    assert_eq!(
        capture_order::plan(
            &order,
            Some(&CompleteHistory {
                batches: &too_many,
                ..history
            }),
            &proposal,
            &f.evidence(3, &empty)
        ),
        Err(Error("CAPTURE_ORDER_LIMIT"))
    );
}
