use super::*;
use flow_model::{
    combined_reconciliation::ReconcileCombinedConsumption,
    native_consumption::{CombinedConsumptionContract, ConsumptionReconciliationHistory},
    native_dispatch_gate::DispatchGate,
    native_task::{Admission, Deployment, Fence, ReadyPage, Receipt, Rejection},
};
use flow_runtime::{
    combined_consumption::{
        CombinedConsumptionCommands, CombinedDispatch, CombinedHoldBinding,
        CombinedHoldObservation, CombinedPlanMatching, CombinedPlannerBinding,
        CombinedWorkerBinding, dispatch_combined, observe_combined_hold, run_registered_combined,
    },
    destination_inbox::{InboxRecovery, InboxWriter},
    operator_recovery::{
        inbox_combined::{
            InboxCombinedVerifier, OriginalOutputProvenance, SqliteOutputProvenance,
            inbox_finality_digest,
        },
        unix_combined::{
            CombinedOperatorError, CombinedReconciliationSelection, CombinedReconciliationVerifier,
            PeerCombinedReconciliationGrant,
            wire::{request as request_combined, serve_one},
        },
    },
};
use flow_store::{
    destination_inbox::Inbox,
    native_task::{CombinedConsumptionHold, CombinedReconciliationRecord},
};
use std::{
    io::ErrorKind,
    net::Shutdown,
    os::unix::{
        fs::PermissionsExt,
        net::{UnixListener, UnixStream},
    },
    path::Path,
};

const PAYLOADS: [&[u8]; 2] = [b"loaded orders", b"order count"];
const OUTPUT_BYTES: u64 = 64;
const COMBINED_DEFINITION: &[u8] = b"combined definition";

fn combined_slots() -> [EmptyOutputSlot; 2] {
    [("loaded", "c", "d"), ("counts", "e", "f")].map(|(asset, co, bind)| EmptyOutputSlot {
        coordinate: format!("asset_coordinate:sha256:{}", co.repeat(64)),
        binding: format!("asset_binding:sha256:{}", bind.repeat(64)),
        asset: asset.into(),
    })
}

fn worker_binding<'a, 'selection>(
    fixture: &'a Fixture,
    planner: CombinedPlannerBinding<'a, 'selection>,
) -> CombinedWorkerBinding<'a, 'selection> {
    CombinedWorkerBinding {
        planner,
        worker: &fixture.worker,
        lease_ms: LEASE,
        artifacts: &fixture.artifacts,
        byte_limit: OUTPUT_BYTES,
        deadline: deadline(),
    }
}

struct Plan {
    id: InvocationId,
    slots: [EmptyOutputSlot; 2],
    outputs: MaterializedOutputContract,
    contract: CombinedConsumptionContract,
}

impl Plan {
    fn submit(fixture: &Fixture, store: &mut SqliteTaskStore) -> Self {
        let slots = combined_slots();
        let outputs = MaterializedOutputContract::new(slots.to_vec()).unwrap();
        let request = fixture.request();
        let writes = outputs.writes(WS).unwrap();
        let contract = store
            .plan_combined_consumption(&request, OPERATION, &outputs, &writes)
            .unwrap();
        let id = InvocationId {
            run: "run".into(),
            revision: "rev".into(),
            task: "combined-load".into(),
        };
        store
            .submit_planned_combined_consumption(
                id.clone(),
                blob_digest(COMBINED_DEFINITION),
                &["extract".into()],
                &request,
                OPERATION,
                &outputs,
                &writes,
            )
            .unwrap();
        Self {
            id,
            slots,
            outputs,
            contract,
        }
    }

    fn args<'a>(
        &'a self,
        fixture: &'a Fixture,
        request: &'a CaptureSelectionRequest<'a>,
    ) -> CombinedDispatch<'a, 'a> {
        CombinedDispatch {
            dispatch: Dispatch {
                id: &self.id,
                worker: &fixture.worker,
                lease_ms: LEASE,
                request,
                operation: OPERATION,
                writes: self.contract.writes(),
            },
            outputs: &self.outputs,
            artifacts: &fixture.artifacts,
            byte_limit: OUTPUT_BYTES,
            deadline: deadline(),
        }
    }

    fn destination(&self, fixture: &Fixture) -> (Inbox, TracedInbox) {
        let path = fixture.root.join("combined-inbox.sqlite");
        let scope = self.contract.intent().scope_digest();
        let writes = self.contract.writes();
        drop(Inbox::initialize(&path, &scope, writes).unwrap());
        (
            Inbox::open_reader(&path, &scope, writes).unwrap(),
            TracedInbox {
                writer: InboxWriter::open(&path, &scope, writes.clone()).unwrap(),
                allow_apply: false,
                lose_ack: false,
                calls: Vec::new(),
            },
        )
    }

    fn prepare(&self, fixture: &Fixture, confirmation: &ConsumptionConfirmation) -> ResultBundle {
        assert!(self.contract.intent().matches_confirmation(confirmation));
        let outputs = self
            .slots
            .iter()
            .zip(PAYLOADS)
            .map(|(slot, bytes)| OutputEvidence {
                coordinate: slot.coordinate.clone(),
                binding: slot.binding.clone(),
                coverage: Coverage::Materialized(
                    fixture
                        .artifacts
                        .install(bytes, OUTPUT_BYTES, deadline())
                        .unwrap(),
                ),
            })
            .collect();
        ResultBundle::new(
            WS,
            ProposedOutcome::Succeeded {
                returned: None,
                checks: vec![],
                outputs,
            },
        )
        .unwrap()
    }

    fn assert_accepted(&self, fixture: &Fixture, inbox: &Inbox, commit: &str) -> Receipt {
        let store = fixture.reopen();
        let receipt = store.lookup(commit).unwrap().unwrap();
        let confirmation = inbox.lookup(self.contract.intent()).unwrap().unwrap();
        let bundle = store.lookup_bundle(commit).unwrap().unwrap();
        assert_eq!(receipt.completion.fence.invocation, self.id);
        assert_eq!(receipt.completion.status, OutcomeStatus::Succeeded);
        assert_eq!(
            receipt.completion.outcome,
            self.contract
                .outcome_digest(&confirmation, &bundle)
                .unwrap()
        );
        assert_eq!(inbox.effect_count().unwrap(), 1);
        assert_eq!(
            store
                .consumed_input(self.contract.intent().scope(), &fixture.exact[0])
                .unwrap()
                .as_deref(),
            Some(commit)
        );
        let materializations = store.materializations(commit).unwrap();
        assert_eq!(materializations.len(), self.slots.len());
        for (slot, payload) in self.slots.iter().zip(PAYLOADS) {
            let output = materializations
                .iter()
                .find(|m| m.coordinate == slot.coordinate)
                .unwrap();
            assert_eq!(output.binding, slot.binding);
            assert_eq!(
                fixture
                    .artifacts
                    .read_verified(&output.artifact, OUTPUT_BYTES, deadline())
                    .unwrap(),
                payload
            );
        }
        assert!(
            store
                .pending_outcomes(10)
                .unwrap()
                .contains(&commit.to_owned())
        );
        assert!(store.inspect_hold(&self.id).unwrap().is_none());
        assert!(
            store
                .inspect_combined_consumption_hold(&self.id)
                .unwrap()
                .is_none()
        );
        receipt
    }
}

struct TracedInbox {
    writer: InboxWriter,
    allow_apply: bool,
    lose_ack: bool,
    calls: Vec<&'static str>,
}

impl DestinationLookup for TracedInbox {
    fn lookup_original(
        &mut self,
        _: &ProtectedConsumptionIntent,
        _: &WriteSet,
    ) -> Option<ConsumptionConfirmation> {
        panic!("combined dispatch must not fall back to destination lookup")
    }

    fn verify_confirmation(&mut self, confirmation: &ConsumptionConfirmation) -> Result<(), Error> {
        self.calls.push("verify");
        self.writer.verify_confirmation(confirmation)
    }
}

impl ProtectedDestination for TracedInbox {
    fn apply_once(
        &mut self,
        intent: &ProtectedConsumptionIntent,
        selection: &CaptureSelection,
        writes: &WriteSet,
    ) -> Option<ConsumptionConfirmation> {
        assert!(
            self.allow_apply,
            "destination called without acknowledged authority"
        );
        assert!(self.calls.is_empty(), "unexpected second destination apply");
        self.calls.push("apply");
        let receipt = self
            .writer
            .apply_once(intent, selection, writes)
            .expect("real inbox delivery");
        (!self.lose_ack).then_some(receipt)
    }
}

#[test]
fn combined_planner_checks_exact_pins_after_reopen_without_admitting_work() {
    let (fixture, mut store) = Fixture::new();
    let deployment = store.deployment().clone();
    let id = InvocationId {
        run: "run".into(),
        revision: "rev".into(),
        task: "combined-planner-load".into(),
    };
    let definition = blob_digest(b"combined planner definition");
    let request = fixture.request();
    let predecessors = ["extract".into()];
    let slots = combined_slots();
    let outputs = MaterializedOutputContract::new(slots.to_vec()).unwrap();
    let writes = outputs.writes(WS).unwrap();
    let binding = CombinedPlannerBinding {
        deployment: &deployment,
        invocation: &id,
        definition: &definition,
        predecessors: &predecessors,
        request: &request,
        operation: OPERATION,
        outputs: &outputs,
        writes: &writes,
    };

    assert!(binding.check(&store).unwrap().is_none());
    let extract = InvocationId {
        task: "extract".into(),
        ..id.clone()
    };
    assert!(
        CombinedPlannerBinding {
            invocation: &extract,
            predecessors: &[],
            ..binding
        }
        .check(&store)
        .unwrap()
        .is_none()
    );
    let other_deployment = Deployment {
        incarnation: "different-incarnation".into(),
        ..deployment.clone()
    };
    let foreign = CombinedPlannerBinding {
        deployment: &other_deployment,
        ..binding
    };
    assert!(matches!(
        foreign.submit(&mut store),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(binding.check(&store).unwrap().is_none());
    binding.submit(&mut store).unwrap();
    // The selector cannot substitute another runnable combined invocation,
    // even if all of its other pins match the registration.
    let other = InvocationId {
        task: "another-combined-load".into(),
        ..id.clone()
    };
    CombinedPlannerBinding {
        invocation: &other,
        ..binding
    }
    .submit(&mut store)
    .unwrap();
    drop(store);

    let assert_unadmitted = |id: &InvocationId| {
        let db = rusqlite::Connection::open_with_flags(
            fixture.root.join("coord.sqlite"),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let state: (String, i64, bool, bool) = db
            .query_row(
                "SELECT state, epoch,
                    EXISTS (SELECT 1 FROM attempt WHERE (run, revision, task) = (?1, ?2, ?3)),
                    EXISTS (SELECT 1 FROM write_reservation WHERE (run, revision, task) = (?1, ?2, ?3))
                 FROM invocation WHERE (run, revision, task) = (?1, ?2, ?3)",
                [&id.run, &id.revision, &id.task],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap();
        assert_eq!(state, ("ready".into(), 0, false, false));
    };
    assert_unadmitted(&id);

    let mut store = fixture.reopen();
    let contract = binding.check(&store).unwrap().expect("exact retained plan");
    let selection = store.plan_capture_inputs(&request).unwrap();
    assert_eq!(
        contract.intent(),
        &ProtectedConsumptionIntent::for_selection(&selection, OPERATION).unwrap()
    );
    assert_eq!(
        contract.outputs().canonical_json(),
        outputs.canonical_json()
    );
    assert_eq!(contract.writes(), &writes);
    assert!(matches!(
        foreign.check(&store),
        Err(CommandError::Rejected(Rejection::Stale))
    ));

    let changed_definition = blob_digest(b"another combined definition");
    let changed_policy = blob_digest(b"another combined policy");
    let changed_selection = CaptureSelectionRequest {
        policy: &changed_policy,
        ..request
    };
    let changed_recipe = CaptureSelectionRequest {
        limit: request.limit + 1,
        ..request
    };
    // A recipe can change even when it resolves to the same exact inputs.
    assert_eq!(
        store.plan_capture_inputs(&changed_recipe).unwrap().digest(),
        selection.digest()
    );
    let mut changed_slots = slots.clone();
    changed_slots[0].binding = format!("asset_binding:sha256:{}", "1".repeat(64));
    let changed_outputs = MaterializedOutputContract::new(changed_slots.to_vec()).unwrap();
    assert_eq!(changed_outputs.writes(WS).unwrap(), writes);
    let partial_writes = WriteSet::new(writes.namespace().clone(), &writes.scopes()[..1]).unwrap();
    let plan = Plan {
        id: id.clone(),
        slots,
        outputs: outputs.clone(),
        contract,
    };
    let (inbox, mut destination) = plan.destination(&fixture);
    let mut refuse = |store: &mut SqliteTaskStore, planner, selector: &InvocationId| {
        run_registered_combined(
            store,
            &mut destination,
            &worker_binding(&fixture, planner),
            selector,
            |_| panic!("refused registration checked input availability"),
            |_| panic!("refused registration prepared outputs"),
        )
    };
    assert_eq!(
        refuse(&mut store, CombinedPlannerBinding { ..binding }, &other).unwrap(),
        DispatchResult::NotAdmitted
    );
    assert!(matches!(
        refuse(&mut store, foreign, &id),
        Err(DispatchError::Preflight(CommandError::Rejected(
            Rejection::Stale
        )))
    ));
    let missing = InvocationId {
        task: "missing-combined-load".into(),
        ..id.clone()
    };
    for miss in [&missing, &extract] {
        assert_eq!(
            refuse(
                &mut store,
                CombinedPlannerBinding {
                    invocation: miss,
                    predecessors: &[],
                    ..binding
                },
                miss,
            )
            .unwrap(),
            DispatchResult::NotAdmitted
        );
    }
    for (pin, changed) in [
        (
            "definition",
            CombinedPlannerBinding {
                definition: &changed_definition,
                ..binding
            },
        ),
        (
            "predecessors",
            CombinedPlannerBinding {
                predecessors: &[],
                ..binding
            },
        ),
        (
            "selection",
            CombinedPlannerBinding {
                request: &changed_selection,
                ..binding
            },
        ),
        (
            "recipe",
            CombinedPlannerBinding {
                request: &changed_recipe,
                ..binding
            },
        ),
        (
            "operation",
            CombinedPlannerBinding {
                operation: "different-load",
                ..binding
            },
        ),
        (
            "output slots",
            CombinedPlannerBinding {
                outputs: &changed_outputs,
                ..binding
            },
        ),
        (
            "writes",
            CombinedPlannerBinding {
                writes: &partial_writes,
                ..binding
            },
        ),
    ] {
        assert!(
            matches!(
                changed.check(&store),
                Err(CommandError::Rejected(Rejection::Conflict))
            ),
            "changed {pin} must conflict with the retained plan"
        );
        assert!(
            matches!(
                refuse(&mut store, changed, &id),
                Err(DispatchError::Preflight(CommandError::Rejected(
                    Rejection::Conflict
                )))
            ),
            "registered execution must reject changed {pin} before preflight callbacks"
        );
    }
    assert!(destination.calls.is_empty());
    assert_eq!(inbox.effect_count().unwrap(), 0);
    assert_unadmitted(&id);
    assert_unadmitted(&other);

    // The accepted extract predecessor and live worker allow the dedicated
    // route below; an unmet predecessor or stale worker cannot mask a claim.
    assert!(store.claim(&id, &fixture.worker, LEASE).unwrap().is_none());
    assert!(
        store
            .claim_once(&id, &fixture.worker, LEASE)
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .reserve_gated_once(&id, &fixture.worker, LEASE)
            .unwrap()
            .is_none()
    );
    assert_unadmitted(&id);
    destination.allow_apply = true;
    let DispatchResult::Accepted(receipt) = run_registered_combined(
        &mut store,
        &mut destination,
        &worker_binding(&fixture, binding),
        &id,
        |selection| fixture.pinned_input_available(selection),
        |confirmation| Ok(plan.prepare(&fixture, confirmation)),
    )
    .unwrap() else {
        panic!("the exact dedicated route must accept the planner's task")
    };
    assert_eq!(destination.calls, ["apply", "verify"]);
    plan.assert_accepted(&fixture, &inbox, &receipt.completion.commit);
}

#[test]
fn combined_dispatch_checks_exact_artifacts_before_admission_and_accepts_both_halves() {
    let (fixture, mut store) = Fixture::new();
    let plan = Plan::submit(&fixture, &mut store);
    let (inbox, mut destination) = plan.destination(&fixture);
    let request = fixture.request();
    let args = || plan.args(&fixture, &request);

    let object = fixture
        .root
        .join(WS)
        .join(fixture.artifact.local_blob_name().unwrap());
    fs::remove_file(object).unwrap();
    assert!(matches!(
        dispatch_combined(
            &mut store,
            &mut destination,
            args(),
            |selection| fixture.pinned_input_available(selection),
            |_| panic!("unexpected output preparation")
        ),
        Err(DispatchError::InputsUnavailable)
    ));
    assert_eq!(inbox.effect_count().unwrap(), 0);
    assert!(store.inspect_hold(&plan.id).unwrap().is_none());
    assert!(
        store
            .inspect_combined_consumption_hold(&plan.id)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        fixture.artifacts.install(BATCH, BYTES, deadline()).unwrap(),
        fixture.artifact
    );

    destination.allow_apply = true;
    let DispatchResult::Accepted(receipt) = dispatch_combined(
        &mut fixture.reopen(),
        &mut destination,
        args(),
        |selection| fixture.pinned_input_available(selection),
        |confirmation| {
            assert_eq!(
                inbox.lookup(plan.contract.intent()).unwrap().as_ref(),
                Some(confirmation)
            );
            Ok(plan.prepare(&fixture, confirmation))
        },
    )
    .unwrap() else {
        panic!("combined native acceptance expected")
    };
    assert_eq!(destination.calls, ["apply", "verify"]);
    assert!(
        store
            .lookup_combined_reconciliation(&plan.id)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        *receipt,
        plan.assert_accepted(&fixture, &inbox, &receipt.completion.commit)
    );
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LostAck {
    Reservation,
    Authorization,
    Destination,
    Completion,
}

#[test]
fn staged_first_output_and_failed_second_output_leave_the_full_combined_hold() {
    let (fixture, mut store) = Fixture::new();
    let plan = Plan::submit(&fixture, &mut store);
    let (inbox, mut destination) = plan.destination(&fixture);
    destination.allow_apply = true;
    let request = fixture.request();
    let mut staged = None;
    assert_eq!(
        dispatch_combined(
            &mut store,
            &mut destination,
            plan.args(&fixture, &request),
            |selection| fixture.pinned_input_available(selection),
            |_| {
                staged = Some(
                    fixture
                        .artifacts
                        .install(PAYLOADS[0], OUTPUT_BYTES, deadline())
                        .unwrap(),
                );
                Err(Error("SECOND_REQUIRED_OUTPUT_FAILED"))
            },
        )
        .unwrap(),
        DispatchResult::Uncertain
    );
    assert_eq!(destination.calls, ["apply"]);
    drop(store);
    let mut store = fixture.reopen();
    assert_eq!(inbox.effect_count().unwrap(), 1);
    assert!(inbox.lookup(plan.contract.intent()).unwrap().is_some());
    assert!(
        fixture
            .root
            .join(WS)
            .join(staged.unwrap().local_blob_name().unwrap())
            .is_file()
    );
    assert_eq!(store.pending_outcomes(10).unwrap(), ["capture-commit"]);
    assert_eq!(
        store
            .consumed_input(plan.contract.intent().scope(), &fixture.exact[0])
            .unwrap(),
        None
    );
    assert_eq!(
        store.cancel(&plan.id).unwrap(),
        Cancellation::HeldForRecovery
    );
    let held = store
        .inspect_combined_consumption_hold(&plan.id)
        .unwrap()
        .unwrap();
    assert_eq!(&held.hold.writes, plan.contract.writes());
    assert_eq!(held.dispatch_gate, DispatchGate::Authorized);
    assert_eq!(
        store
            .lookup_combined_output_provenance(&held.hold, &held.contract.digest())
            .unwrap(),
        None
    );
    for (i, scope) in held.hold.writes.scopes().iter().enumerate() {
        let writes = WriteSet::new(
            held.hold.writes.namespace().clone(),
            std::slice::from_ref(scope),
        )
        .unwrap();
        let contender = invocation(
            &format!("partial-output-contender-{i}"),
            blob_digest(b"in"),
            blob_digest(b"out"),
        );
        store.submit_scoped(&contender, &writes).unwrap();
        assert!(
            store
                .claim(&contender.id, &fixture.worker, LEASE)
                .unwrap()
                .is_none()
        );
    }
}

#[test]
fn registered_combined_does_not_retry_after_lost_acknowledgments() {
    use LostAck::{Authorization, Completion as CompletionAck, Destination, Reservation};
    for lost in [Reservation, Authorization, Destination, CompletionAck] {
        let (fixture, mut store) = Fixture::new();
        let plan = Plan::submit(&fixture, &mut store);
        let (inbox, mut destination) = plan.destination(&fixture);
        let request = fixture.request();
        let deployment = store.deployment().clone();
        let definition = blob_digest(COMBINED_DEFINITION);
        let predecessors = ["extract".into()];
        let binding = || {
            worker_binding(
                &fixture,
                CombinedPlannerBinding {
                    deployment: &deployment,
                    invocation: &plan.id,
                    definition: &definition,
                    predecessors: &predecessors,
                    request: &request,
                    operation: OPERATION,
                    outputs: &plan.outputs,
                    writes: plan.contract.writes(),
                },
            )
        };
        destination.allow_apply = matches!(lost, Destination | CompletionAck);
        destination.lose_ack = lost == Destination;
        let mut fault = NativeAckFault::new(store, Some(lost));
        let result = run_registered_combined(
            &mut fault,
            &mut destination,
            &binding(),
            &plan.id,
            |selection| fixture.pinned_input_available(selection),
            |confirmation| {
                assert_eq!(lost, CompletionAck, "unexpected output preparation");
                Ok(plan.prepare(&fixture, confirmation))
            },
        );
        match lost {
            Reservation => assert!(matches!(result, Err(DispatchError::Claim(_))), "{result:?}"),
            Authorization => assert!(
                matches!(result, Err(DispatchError::Authorization(_))),
                "{result:?}"
            ),
            Destination => assert_eq!(result.unwrap(), DispatchResult::Uncertain),
            CompletionAck => {
                let Err(DispatchError::Acceptance { commit, .. }) = result else {
                    panic!("unacknowledged completion must report uncertainty: {result:?}")
                };
                assert_eq!(fault.commit.as_deref(), Some(commit.as_str()));
                plan.assert_accepted(&fixture, &inbox, &commit);
            }
        }
        assert_eq!(
            destination.calls.as_slice(),
            match lost {
                Reservation | Authorization => &[][..],
                Destination => &["apply"],
                CompletionAck => &["apply", "verify"],
            }
        );
        assert_eq!(
            inbox.effect_count().unwrap(),
            u64::from(destination.allow_apply)
        );
        assert_eq!(
            inbox.lookup(plan.contract.intent()).unwrap().is_some(),
            destination.allow_apply
        );

        let fence = fault.reserved.take().expect("reservation committed");
        drop(fault);
        let mut store = fixture.reopen();
        destination.allow_apply = false;
        assert_eq!(
            run_registered_combined(
                &mut store,
                &mut destination,
                &binding(),
                &plan.id,
                |selection| fixture.pinned_input_available(selection),
                |_| panic!("unexpected replay"),
            )
            .unwrap(),
            DispatchResult::NotAdmitted
        );
        if lost == CompletionAck {
            continue;
        }
        assert_eq!(
            store
                .consumed_input(plan.contract.intent().scope(), &fixture.exact[0])
                .unwrap(),
            None
        );
        assert_eq!(store.pending_outcomes(10).unwrap(), ["capture-commit"]);
        assert_eq!(
            store.cancel(&plan.id).unwrap(),
            Cancellation::HeldForRecovery
        );
        let mut store = fixture.reopen();
        let hold = store.inspect_hold(&plan.id).unwrap().unwrap();
        let writes = plan.contract.writes();
        assert_eq!(&hold.writes, writes);
        assert_eq!(hold.summary.invocation, fence.invocation);
        assert_eq!(hold.summary.attempt, fence.attempt);
        assert_eq!(hold.summary.epoch, fence.epoch);
        assert_eq!(hold.summary.reason, HoldReason::CancelledAfterAdmission);
        let evidence = store
            .inspect_combined_consumption_hold(&plan.id)
            .unwrap()
            .expect("lost acknowledgment must leave exact combined evidence");
        assert_eq!(evidence.hold, hold);
        assert_eq!(evidence.contract.intent(), plan.contract.intent());
        assert_eq!(evidence.contract.writes(), writes);
        assert_eq!(evidence.contract.digest(), plan.contract.digest());
        assert_eq!(
            evidence.dispatch_gate,
            if lost == Reservation {
                DispatchGate::Reserved
            } else {
                DispatchGate::Authorized
            }
        );
        // Even an authorized combined hold is not a legacy consumption lookup.
        // TracedInbox rejects any attempt to look up the destination operation.
        assert!(matches!(
            lookup_held(&store, &mut destination, &plan.id).unwrap(),
            HeldLookup::NoHeldConsumption
        ));

        for (i, scope) in writes.scopes().iter().enumerate() {
            let scoped =
                WriteSet::new(writes.namespace().clone(), std::slice::from_ref(scope)).unwrap();
            let contender = invocation(
                &format!("overlap-{i}"),
                blob_digest(b"in"),
                blob_digest(b"out"),
            );
            store.submit_scoped(&contender, &scoped).unwrap();
            assert!(
                store
                    .claim(&contender.id, &fixture.worker, LEASE)
                    .unwrap()
                    .is_none()
            );
        }
        let unrelated = invocation("independent", blob_digest(b"in"), blob_digest(b"out"));
        store.submit_scoped(&unrelated, &fixture.writes).unwrap();
        assert!(
            store
                .claim(&unrelated.id, &fixture.worker, LEASE)
                .unwrap()
                .is_some()
        );

        store.deactivate().unwrap();
        let restored = SqliteTaskStore::restore_inactive(
            &fixture.root.join("coord.sqlite"),
            &fixture.root.join("combined-restored.sqlite"),
        )
        .unwrap();
        let restored_evidence = restored
            .inspect_combined_consumption_hold(&plan.id)
            .unwrap()
            .expect("inactive copy must retain exact combined evidence");
        assert_eq!(restored_evidence.hold, evidence.hold);
        assert_eq!(
            restored_evidence.contract.intent(),
            evidence.contract.intent()
        );
        assert_eq!(
            restored_evidence.contract.digest(),
            evidence.contract.digest()
        );
        assert_eq!(restored_evidence.dispatch_gate, evidence.dispatch_gate);
    }
}

struct TracedInboxLookup {
    reader: InboxRecovery,
    reject_verification: bool,
    calls: Vec<&'static str>,
}

impl DestinationLookup for TracedInboxLookup {
    fn lookup_original(
        &mut self,
        intent: &ProtectedConsumptionIntent,
        writes: &WriteSet,
    ) -> Option<ConsumptionConfirmation> {
        self.calls.push("lookup");
        self.reader.lookup_original(intent, writes)
    }

    fn verify_confirmation(&mut self, confirmation: &ConsumptionConfirmation) -> Result<(), Error> {
        self.calls.push("verify");
        self.reader.verify_confirmation(confirmation)?;
        if self.reject_verification {
            return Err(Error("DESTINATION_VERIFICATION_UNAVAILABLE"));
        }
        Ok(())
    }
}

#[test]
fn combined_hold_observes_the_inbox_without_accepting_or_releasing() {
    for lost in [
        LostAck::Reservation,
        LostAck::Authorization,
        LostAck::Destination,
    ] {
        let (fixture, mut store) = Fixture::new();
        let plan = Plan::submit(&fixture, &mut store);
        let (inbox, mut writer) = plan.destination(&fixture);
        let intent = plan.contract.intent();
        let writes = plan.contract.writes();
        let binding = || CombinedHoldBinding { intent, writes };
        let mut reader = TracedInboxLookup {
            reader: InboxRecovery::open(
                &fixture.root.join("combined-inbox.sqlite"),
                &intent.scope_digest(),
                writes.clone(),
            )
            .unwrap(),
            reject_verification: false,
            calls: Vec::new(),
        };
        assert!(matches!(
            observe_combined_hold(&store, &mut reader, &plan.id, binding()).unwrap(),
            CombinedHoldObservation::NoHold
        ));
        assert!(reader.calls.is_empty());

        writer.allow_apply = lost == LostAck::Destination;
        writer.lose_ack = writer.allow_apply;
        let mut fault = NativeAckFault::new(store, Some(lost));
        let request = fixture.request();
        let result = dispatch_combined(
            &mut fault,
            &mut writer,
            plan.args(&fixture, &request),
            |selection| fixture.pinned_input_available(selection),
            |_| panic!("lost acknowledgment must not prepare outputs"),
        );
        assert!(matches!(
            (lost, result),
            (LostAck::Reservation, Err(DispatchError::Claim(_)))
                | (LostAck::Authorization, Err(DispatchError::Authorization(_)))
                | (LostAck::Destination, Ok(DispatchResult::Uncertain))
        ));
        drop(fault);
        drop(writer);

        let mut store = fixture.reopen();
        assert_eq!(
            store.cancel(&plan.id).unwrap(),
            Cancellation::HeldForRecovery
        );
        let before = store
            .inspect_combined_consumption_hold(&plan.id)
            .unwrap()
            .unwrap();
        let assert_exact_hold = |held: &CombinedConsumptionHold| {
            assert_eq!(held.hold, before.hold);
            assert_eq!(held.dispatch_gate, before.dispatch_gate);
            assert_eq!(held.contract.digest(), plan.contract.digest());
        };
        let assert_unresolved = |observation| {
            let CombinedHoldObservation::Unresolved(held) = observation else {
                panic!("expected unresolved combined hold after {lost:?} loss")
            };
            assert_exact_hold(&held);
        };

        let committed = lost == LostAck::Destination;
        if committed {
            // Both negative controls reach an authorized hold with a real receipt.
            let other_policy = blob_digest(b"different load policy");
            let other_selection = CaptureSelectionRequest {
                policy: &other_policy,
                ..request
            };
            let other_intent = ProtectedConsumptionIntent::for_selection(
                &store.plan_capture_inputs(&other_selection).unwrap(),
                OPERATION,
            )
            .unwrap();
            let partial_writes =
                WriteSet::new(writes.namespace().clone(), &writes.scopes()[..1]).unwrap();
            for mismatch in [
                CombinedHoldBinding {
                    intent: &other_intent,
                    writes,
                },
                CombinedHoldBinding {
                    intent,
                    writes: &partial_writes,
                },
            ] {
                assert_unresolved(
                    observe_combined_hold(&store, &mut reader, &plan.id, mismatch).unwrap(),
                );
                assert!(
                    reader.calls.is_empty(),
                    "mismatched pins must not contact the inbox"
                );
            }

            reader.reject_verification = true;
            assert_unresolved(
                observe_combined_hold(&store, &mut reader, &plan.id, binding()).unwrap(),
            );
            assert_eq!(reader.calls, ["lookup", "verify"]);
            reader.calls.clear();

            reader.reject_verification = false;
            let CombinedHoldObservation::Confirmed { held, confirmation } =
                observe_combined_hold(&store, &mut reader, &plan.id, binding()).unwrap()
            else {
                panic!("verified inbox receipt must confirm the original consumption")
            };
            assert_exact_hold(&held);
            assert_eq!(
                inbox.lookup(intent).unwrap().as_ref(),
                Some(confirmation.as_ref())
            );
            assert_eq!(reader.calls, ["lookup", "verify"]);
            assert_combined_reconciliation_binds_evidence(
                &fixture,
                &store,
                &plan,
                &held,
                *confirmation,
                &other_selection,
            );
        } else {
            assert_unresolved(
                observe_combined_hold(&store, &mut reader, &plan.id, binding()).unwrap(),
            );
            if lost == LostAck::Reservation {
                assert!(reader.calls.is_empty());
            } else {
                assert_eq!(reader.calls, ["lookup"]);
            }
            assert!(inbox.lookup(intent).unwrap().is_none());
        }

        assert_eq!(inbox.effect_count().unwrap(), u64::from(committed));
        assert_eq!(
            store
                .consumed_input(intent.scope(), &fixture.exact[0])
                .unwrap(),
            None
        );
        assert_eq!(store.pending_outcomes(10).unwrap(), ["capture-commit"]);
        assert!(store.lookup_hold_release(&plan.id).unwrap().is_none());
        assert_exact_hold(
            &store
                .inspect_combined_consumption_hold(&plan.id)
                .unwrap()
                .unwrap(),
        );
        for (i, scope) in writes.scopes().iter().enumerate() {
            let scoped =
                WriteSet::new(writes.namespace().clone(), std::slice::from_ref(scope)).unwrap();
            let contender = invocation(
                &format!("observe-overlap-{i}"),
                blob_digest(b"in"),
                blob_digest(b"out"),
            );
            store.submit_scoped(&contender, &scoped).unwrap();
            assert!(
                store
                    .claim(&contender.id, &fixture.worker, LEASE)
                    .unwrap()
                    .is_none()
            );
        }
    }
}

fn assert_combined_reconciliation_binds_evidence(
    fixture: &Fixture,
    store: &SqliteTaskStore,
    plan: &Plan,
    held: &CombinedConsumptionHold,
    confirmation: ConsumptionConfirmation,
    other_selection: &CaptureSelectionRequest<'_>,
) {
    let active = store.deployment();
    let contract = &held.contract;
    let gate = held.dispatch_gate;
    assert_eq!(gate, DispatchGate::Authorized);
    // Supply fixture output evidence separately; the inbox cannot recover it.
    let bundle = plan.prepare(fixture, &confirmation);
    let mut request = ReconcileCombinedConsumption {
        authority: active.clone(),
        hold: held.hold.clone(),
        contract_digest: contract.digest(),
        actor: StableKey::new("operator").unwrap(),
        reason: StableKey::new("confirmed-combined-inbox").unwrap(),
        commit: StableKey::new("reconciled-combined-load").unwrap(),
        // Stand-in for a trusted finality assessment of the terminal inbox
        // delivery. The model binds this pin; it does not establish finality.
        finality_digest: blob_digest(
            format!(
                "test inbox terminal delivery: {}",
                confirmation.receipt_digest()
            )
            .as_bytes(),
        ),
        confirmation,
        bundle,
    };
    let generation = held.hold.summary.generation + 1;
    let audit_at = |request: &ReconcileCombinedConsumption| {
        request
            .validate(active, &held.hold, gate, contract)?
            .audit_digest(generation)
    };
    let validated = request
        .validate(active, &held.hold, gate, contract)
        .unwrap();
    let outcome = contract
        .outcome_digest(&request.confirmation, &request.bundle)
        .unwrap();
    assert_eq!(validated.outcome_digest(), outcome);
    let audit = validated.audit_digest(generation).unwrap();
    assert_eq!(audit, audit_at(&request).unwrap());
    assert!(
        validated
            .audit_digest(held.hold.summary.generation)
            .is_err()
    );
    assert_ne!(audit, validated.audit_digest(generation + 1).unwrap());

    for wrong_gate in [
        DispatchGate::Reserved,
        DispatchGate::SealedWithoutAuthorization,
    ] {
        assert!(
            request
                .validate(active, &held.hold, wrong_gate, contract)
                .is_err()
        );
    }
    let mut wrong_hold = held.hold.clone();
    wrong_hold.summary.generation += 1;
    assert!(
        request
            .validate(active, &wrong_hold, gate, contract)
            .is_err()
    );
    wrong_hold = held.hold.clone();
    let writes = contract.writes();
    wrong_hold.writes = WriteSet::new(writes.namespace().clone(), &writes.scopes()[..1]).unwrap();
    assert!(
        request
            .validate(active, &wrong_hold, gate, contract)
            .is_err()
    );
    let mut wrong_authority = active.clone();
    wrong_authority.incarnation = "different-incarnation".into();
    assert!(
        request
            .validate(&wrong_authority, &held.hold, gate, contract)
            .is_err()
    );

    // Same full writes and output slots, but a different pinned consumption policy.
    let changed_contract = store
        .plan_combined_consumption(other_selection, OPERATION, &plan.outputs, contract.writes())
        .unwrap();
    assert_eq!(changed_contract.writes(), contract.writes());
    assert_ne!(changed_contract.digest(), contract.digest());
    assert!(
        request
            .validate(active, &held.hold, gate, &changed_contract)
            .is_err()
    );
    let contract_digest =
        std::mem::replace(&mut request.contract_digest, changed_contract.digest());
    let rejected = |request: &ReconcileCombinedConsumption| {
        request
            .validate(active, &held.hold, gate, contract)
            .is_err()
    };
    assert!(rejected(&request));
    request.contract_digest = contract_digest;

    let finality = std::mem::take(&mut request.finality_digest);
    assert!(rejected(&request));
    request.finality_digest = blob_digest(b"another finality assessment");
    let reassessed = request
        .validate(active, &held.hold, gate, contract)
        .unwrap();
    assert_eq!(reassessed.outcome_digest(), outcome);
    assert_ne!(reassessed.audit_digest(generation).unwrap(), audit);
    request.finality_digest = finality;

    let ProposedOutcome::Succeeded { outputs, .. } = request.bundle.proposal() else {
        panic!("fixture must propose both materializations")
    };
    request.bundle = ResultBundle::new(
        WS,
        ProposedOutcome::Succeeded {
            returned: None,
            checks: vec![],
            outputs: outputs[..1].to_vec(),
        },
    )
    .unwrap();
    assert!(rejected(&request));

    let reopened = fixture.reopen();
    assert!(reopened.lookup(request.commit.as_str()).unwrap().is_none());
    assert!(
        reopened
            .lookup_bundle(request.commit.as_str())
            .unwrap()
            .is_none()
    );
}

struct OriginalEvidenceVerifier<F>(F);

impl<F> CombinedReconciliationVerifier for OriginalEvidenceVerifier<F>
where
    F: FnMut(&ReconcileCombinedConsumption) -> Result<(), Error>,
{
    fn verify_original(&mut self, request: &ReconcileCombinedConsumption) -> Result<(), Error> {
        (self.0)(request)
    }
}

fn exchange_combined(
    listener: &UnixListener,
    socket: &Path,
    uid: u32,
    selection: &CombinedReconciliationSelection,
    serve: impl FnOnce(&mut UnixStream),
) -> Result<(), CombinedOperatorError> {
    // Bound the test's accept even if the client rejects the socket locally.
    std::thread::scope(|scope| {
        let client = scope.spawn(|| request_combined(socket, uid, selection));
        let until = deadline();
        let mut stream = loop {
            match listener.accept() {
                Ok((stream, _)) => break stream,
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    assert!(
                        !client.is_finished() && Instant::now() < until,
                        "combined client did not connect to the private socket"
                    );
                    std::thread::sleep(Duration::from_millis(1));
                }
                Err(e) => panic!("accept combined request: {e}"),
            }
        };
        serve(&mut stream);
        drop(stream);
        let result = client.join().unwrap();
        assert_eq!(listener.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
        result
    })
}

#[test]
fn combined_reconciliation_recovers_committed_provenance_after_lost_ack() {
    exercise_combined_reconciliation(ProvenanceCase::Reconcile);
}

#[test]
fn combined_reconciliation_lost_unix_reply_is_resolved_by_passive_history() {
    exercise_combined_reconciliation(ProvenanceCase::ReconcileLostReply);
}

#[test]
fn combined_reconciliation_refuses_missing_producer_provenance() {
    exercise_combined_reconciliation(ProvenanceCase::Missing);
}

#[test]
fn combined_provenance_replay_ack_leaves_hold_unresolved_and_survives_restore() {
    exercise_combined_reconciliation(ProvenanceCase::RestoreHeld);
}

#[derive(PartialEq)]
enum ProvenanceCase {
    Reconcile,
    ReconcileLostReply,
    Missing,
    RestoreHeld,
}

fn exercise_combined_reconciliation(case: ProvenanceCase) {
    let record_provenance = case != ProvenanceCase::Missing;
    let (fixture, mut store) = Fixture::new();
    let plan = Plan::submit(&fixture, &mut store);
    let (inbox, mut writer) = plan.destination(&fixture);
    let intent = plan.contract.intent();
    let writes = plan.contract.writes();
    writer.allow_apply = true;
    let native_path = fixture.root.join("coord.sqlite");

    // The original producer returns the exact bundle. Fault only the native
    // provenance step, after the inbox effect but before native acceptance.
    if !record_provenance {
        rusqlite::Connection::open(&native_path)
            .unwrap()
            .execute_batch(
                "CREATE TRIGGER fail_combined_provenance BEFORE INSERT ON combined_output_provenance
                 BEGIN SELECT RAISE(ABORT, 'fixture'); END;",
            )
            .unwrap();
    }
    let mut original_bundle = None;
    let mut trace = NativeAckFault::new(store, None);
    trace.provenance_reply = match case {
        ProvenanceCase::Reconcile | ProvenanceCase::ReconcileLostReply => ProvenanceReply::Lost,
        ProvenanceCase::Missing => ProvenanceReply::Normal,
        ProvenanceCase::RestoreHeld => ProvenanceReply::Replay,
    };
    let request = fixture.request();
    let result = dispatch_combined(
        &mut trace,
        &mut writer,
        plan.args(&fixture, &request),
        |selection| fixture.pinned_input_available(selection),
        |confirmation| {
            let bundle = plan.prepare(&fixture, confirmation);
            original_bundle = Some(bundle.clone());
            Ok(bundle)
        },
    );
    match case {
        ProvenanceCase::Reconcile | ProvenanceCase::ReconcileLostReply => assert!(matches!(
            result,
            Err(DispatchError::Provenance(CommandError::Rejected(
                Rejection::Stale
            )))
        )),
        ProvenanceCase::Missing => {
            assert!(matches!(
                result,
                Err(DispatchError::Provenance(CommandError::Sqlite(_)))
            ));
            rusqlite::Connection::open(&native_path)
                .unwrap()
                .execute_batch("DROP TRIGGER fail_combined_provenance")
                .unwrap();
        }
        ProvenanceCase::RestoreHeld => assert_eq!(result.unwrap(), DispatchResult::Uncertain),
    }
    assert!(trace.provenance_attempted);
    assert!(trace.commit.is_none());
    assert_eq!(writer.calls, ["apply"]);
    let original_fence = trace.reserved.unwrap();
    let bundle = original_bundle.unwrap();
    let original_outputs = blob_digest(bundle.canonical_bytes());
    drop(trace.store);

    let mut store = fixture.reopen();
    assert_eq!(store.pending_outcomes(10).unwrap(), ["capture-commit"]);
    assert_eq!(
        store
            .consumed_input(intent.scope(), &fixture.exact[0])
            .unwrap(),
        None
    );
    writer.allow_apply = false;
    assert_eq!(
        dispatch_combined(
            &mut store,
            &mut writer,
            plan.args(&fixture, &request),
            |selection| fixture.pinned_input_available(selection),
            |_| panic!("uncertain provenance must not replay output preparation"),
        )
        .unwrap(),
        DispatchResult::NotAdmitted
    );
    assert_eq!(writer.calls, ["apply"]);
    assert_eq!(inbox.effect_count().unwrap(), 1);
    drop(writer);

    if case == ProvenanceCase::RestoreHeld {
        // An explicit native exact replay is a no-op, not a dispatch retry.
        assert!(
            !store
                .record_combined_output_provenance(&original_fence, &bundle)
                .unwrap()
        );
    }
    assert_eq!(
        store.cancel(&plan.id).unwrap(),
        Cancellation::HeldForRecovery
    );
    assert!(
        store
            .record_combined_output_provenance(&original_fence, &bundle)
            .is_err()
    );
    drop(store);
    let mut store = fixture.reopen();
    let mut reader = InboxRecovery::open(
        &fixture.root.join("combined-inbox.sqlite"),
        &intent.scope_digest(),
        writes.clone(),
    )
    .unwrap();
    let CombinedHoldObservation::Confirmed { held, confirmation } = observe_combined_hold(
        &store,
        &mut reader,
        &plan.id,
        CombinedHoldBinding { intent, writes },
    )
    .unwrap() else {
        panic!("expected the durable receipt of the original attempt")
    };
    assert_eq!(
        inbox.lookup(intent).unwrap().as_ref(),
        Some(confirmation.as_ref())
    );
    assert_eq!(held.hold.summary.invocation, original_fence.invocation);
    assert_eq!(held.hold.summary.attempt, original_fence.attempt);
    assert_eq!(held.hold.summary.epoch, original_fence.epoch);
    assert_eq!(
        held.hold.summary.reason,
        HoldReason::CancelledAfterAdmission
    );
    assert_eq!(&held.hold.writes, writes);
    assert_eq!(held.dispatch_gate, DispatchGate::Authorized);
    assert_eq!(held.contract.digest(), plan.contract.digest());
    assert!(store.lookup_hold_release(&plan.id).unwrap().is_none());
    let open_provenance =
        || SqliteOutputProvenance::new(SqliteTaskStore::open_read_only(&native_path).unwrap());
    let mut provenance = open_provenance();
    let contract_digest = held.contract.digest();
    assert_eq!(
        provenance
            .lookup_original_bundle_digest(&held.hold, &contract_digest)
            .unwrap()
            .as_deref(),
        record_provenance.then_some(original_outputs.as_str())
    );
    if record_provenance {
        let mut wrong_attempt = held.hold.clone();
        wrong_attempt.summary.attempt = "different-attempt".into();
        let mut wrong_generation = held.hold.clone();
        wrong_generation.summary.generation += 1;
        for (hold, digest) in [
            (&wrong_attempt, contract_digest.clone()),
            (&wrong_generation, contract_digest.clone()),
            (&held.hold, blob_digest(b"another combined contract")),
        ] {
            assert_eq!(
                provenance
                    .lookup_original_bundle_digest(hold, &digest)
                    .unwrap(),
                None
            );
        }
    }
    drop(provenance);
    if case == ProvenanceCase::RestoreHeld {
        store.deactivate().unwrap();
        let restored_path = fixture.root.join("held-provenance-restored.sqlite");
        let source = rusqlite::Connection::open(&native_path).unwrap();
        let set_state = |state: &str| {
            assert_eq!(
                source
                    .execute(
                        "UPDATE attempt SET state = ?1 WHERE id = ?2",
                        [state, &original_fence.attempt],
                    )
                    .unwrap(),
                1
            );
        };
        set_state("expired");
        assert!(matches!(
            SqliteTaskStore::restore_inactive(&native_path, &restored_path),
            Err(CommandError::Format)
        ));
        assert!(!restored_path.exists());
        set_state("held");
        let mut restored = SqliteTaskStore::restore_inactive(&native_path, &restored_path).unwrap();
        let deployment = restored.activate_restored().unwrap();
        assert_ne!(deployment, original_fence.deployment);
        let reader = SqliteTaskStore::open_read_only(&restored_path).unwrap();
        assert_eq!(
            reader.inspect_hold(&plan.id).unwrap().as_ref(),
            Some(&held.hold)
        );
        assert_eq!(
            reader
                .lookup_combined_output_provenance(&held.hold, &contract_digest)
                .unwrap()
                .as_deref(),
            Some(original_outputs.as_str())
        );
        assert_eq!(inbox.effect_count().unwrap(), 1);
        return;
    }
    let open_verifier = || {
        let reader = InboxRecovery::open(
            &fixture.root.join("combined-inbox.sqlite"),
            &intent.scope_digest(),
            writes.clone(),
        )
        .unwrap();
        InboxCombinedVerifier::new(reader, intent.clone(), open_provenance())
    };
    let actor = StableKey::new("fixture-authenticated-operator").unwrap();
    let request = ReconcileCombinedConsumption {
        authority: store.deployment().clone(),
        hold: held.hold.clone(),
        contract_digest,
        actor,
        reason: StableKey::new("accept-original-combined-work").unwrap(),
        commit: StableKey::new("reconciled-combined-work").unwrap(),
        finality_digest: inbox_finality_digest(intent, &confirmation),
        confirmation: *confirmation,
        bundle,
    };
    let commit = request.commit.as_str().to_owned();

    let overlapping: Vec<_> = writes
        .scopes()
        .iter()
        .enumerate()
        .map(|(i, scope)| {
            let scoped =
                WriteSet::new(writes.namespace().clone(), std::slice::from_ref(scope)).unwrap();
            let contender = invocation(
                &format!("reconcile-overlap-{i}"),
                blob_digest(b"in"),
                blob_digest(b"out"),
            );
            store.submit_scoped(&contender, &scoped).unwrap();
            contender.id
        })
        .collect();
    let assert_unaccepted = || {
        let mut reopened = fixture.reopen();
        assert!(
            reopened
                .lookup_combined_reconciliation(&plan.id)
                .unwrap()
                .is_none()
        );
        assert_eq!(
            reopened.inspect_hold(&plan.id).unwrap(),
            Some(held.hold.clone())
        );
        assert!(reopened.lookup(&commit).unwrap().is_none());
        assert!(reopened.lookup_bundle(&commit).unwrap().is_none());
        assert!(reopened.materializations(&commit).unwrap().is_empty());
        assert_eq!(reopened.pending_outcomes(10).unwrap(), ["capture-commit"]);
        assert_eq!(
            reopened
                .consumed_input(intent.scope(), &fixture.exact[0])
                .unwrap(),
            None
        );
        for id in &overlapping {
            assert!(
                reopened
                    .claim(id, &fixture.worker, LEASE)
                    .unwrap()
                    .is_none()
            );
        }
        assert_eq!(inbox.effect_count().unwrap(), 1);
    };

    if record_provenance {
        let verify = |candidate: &ReconcileCombinedConsumption| {
            open_verifier().verify_original(candidate).is_ok()
        };
        // Even independently authenticated evidence cannot accept the whole
        // result when the local artifacts cannot be verified within the budget.
        assert!(verify(&request));
        assert!(matches!(
            store.reconcile_combined_consumption(
                &request,
                verify,
                &fixture.artifacts,
                1,
                deadline()
            ),
            Err(CommandError::Artifact(_))
        ));
        assert_unaccepted();

        // Abort the final audit insert after acceptance, progress, and release
        // have been staged. Open the independent verifier on the canonical
        // schema first; new connections must reject the injected trigger.
        let mut fault_verifier = open_verifier();
        let control = rusqlite::Connection::open(&native_path).unwrap();
        control
            .execute_batch(
                "CREATE TRIGGER fail_combined_resolution BEFORE INSERT ON consumption_reconciliation
            WHEN NEW.finality_digest IS NOT NULL BEGIN SELECT RAISE(ABORT, 'fixture'); END;",
            )
            .unwrap();
        assert!(matches!(
            store.reconcile_combined_consumption(
                &request,
                |candidate| fault_verifier.verify_original(candidate).is_ok(),
                &fixture.artifacts,
                OUTPUT_BYTES,
                deadline()
            ),
            Err(CommandError::Sqlite(_))
        ));
        assert!(matches!(
            SqliteTaskStore::open_read_only(&native_path),
            Err(CommandError::Format)
        ));
        control
            .execute_batch("DROP TRIGGER fail_combined_resolution")
            .unwrap();
        assert_unaccepted();
    }

    let socket = fixture.root.join("combined.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    fs::set_permissions(&socket, fs::Permissions::from_mode(0o600)).unwrap();
    listener.set_nonblocking(true).unwrap();
    let uid = rustix::process::geteuid().as_raw();
    let deployment = request.authority.clone();
    let mut grant = PeerCombinedReconciliationGrant {
        uid,
        decision: request,
    };
    let selected = || CombinedReconciliationSelection {
        deployment: deployment.clone(),
        invocation: plan.id.clone(),
        attempt: StableKey::new(&held.hold.summary.attempt).unwrap(),
        hold_generation: held.hold.summary.generation,
    };
    let no_verify = |_: &ReconcileCombinedConsumption| -> Result<(), Error> {
        panic!("denied requests and exact replays must not contact the verifier")
    };
    let exchange = |selection: &CombinedReconciliationSelection,
                    serve: &mut dyn FnMut(&mut UnixStream)| {
        exchange_combined(&listener, &socket, uid, selection, serve)
    };
    let assert_denied = |store: &mut SqliteTaskStore,
                         grant: &mut PeerCombinedReconciliationGrant| {
        let deny = |store: &mut SqliteTaskStore,
                    grant: &PeerCombinedReconciliationGrant,
                    selection: &CombinedReconciliationSelection| {
            assert_eq!(
                exchange(selection, &mut |stream| {
                    serve_one(
                        stream,
                        grant,
                        store,
                        &mut OriginalEvidenceVerifier(no_verify),
                        &fixture.artifacts,
                        OUTPUT_BYTES,
                        deadline(),
                    )
                    .unwrap();
                }),
                Err(CombinedOperatorError::Denied)
            );
        };
        grant.uid = uid ^ 1;
        deny(store, grant, &selected());
        grant.uid = uid;
        let mut wrong_namespace = selected();
        wrong_namespace.deployment.namespace = "different-namespace".into();
        let mut wrong_deployment = selected();
        wrong_deployment.deployment.incarnation = "different-incarnation".into();
        let mut wrong_run = selected();
        wrong_run.invocation.run = "different-run".into();
        let mut wrong_revision = selected();
        wrong_revision.invocation.revision = "different-revision".into();
        let mut wrong_task = selected();
        wrong_task.invocation.task = "different-task".into();
        for selection in [
            wrong_namespace,
            wrong_deployment,
            wrong_run,
            wrong_revision,
            wrong_task,
            CombinedReconciliationSelection {
                attempt: StableKey::new("different-attempt").unwrap(),
                ..selected()
            },
            CombinedReconciliationSelection {
                hold_generation: held.hold.summary.generation + 1,
                ..selected()
            },
        ] {
            deny(store, grant, &selection);
        }
    };
    assert_denied(&mut store, &mut grant);
    assert_unaccepted();

    let assess = |store: &mut SqliteTaskStore,
                  grant: &PeerCombinedReconciliationGrant,
                  expect_verification: bool,
                  lose_reply: bool| {
        // Each candidate passes model validation; native provenance can
        // still reject it before the separately provisioned verifier runs.
        grant
            .decision
            .validate(
                store.deployment(),
                &held.hold,
                held.dispatch_gate,
                &held.contract,
            )
            .unwrap();
        let mut verifier = open_verifier();
        let mut called = false;
        let result = exchange(&selected(), &mut |stream| {
            let reply = lose_reply.then(|| stream.try_clone().unwrap());
            let served = serve_one(
                stream,
                grant,
                store,
                &mut OriginalEvidenceVerifier(|candidate: &ReconcileCombinedConsumption| {
                    assert!(!called);
                    called = true;
                    let verified = verifier.verify_original(candidate);
                    if let Some(reply) = &reply {
                        assert!(verified.is_ok());
                        // The request has arrived; make its reply undeliverable
                        // without interfering with the pending native commit.
                        reply.shutdown(Shutdown::Write).unwrap();
                    }
                    verified
                }),
                &fixture.artifacts,
                OUTPUT_BYTES,
                deadline(),
            );
            if lose_reply {
                assert_eq!(served.unwrap_err().kind(), ErrorKind::BrokenPipe);
            } else {
                served.unwrap();
            }
        });
        assert_eq!(called, expect_verification, "concrete verifier invocation");
        result
    };
    if !record_provenance {
        // The original artifact bytes and exact receipt are available, but no
        // independently attributable producer record exists.
        assert!(matches!(
            assess(&mut store, &grant, true, false),
            Err(CombinedOperatorError::DecisionUnconfirmed)
        ));
        assert_unaccepted();
        return;
    }

    // The same confirmed receipt does not establish finality on its own.
    let finality = std::mem::replace(
        &mut grant.decision.finality_digest,
        blob_digest(b"unverified finality assessment"),
    );
    assert!(matches!(
        assess(&mut store, &grant, true, false),
        Err(CombinedOperatorError::DecisionUnconfirmed)
    ));
    assert_unaccepted();
    grant.decision.finality_digest = finality;

    // A matching intent and a recomputed finality digest cannot substitute
    // for the exact receipt retained in the inbox.
    let receipt = grant.decision.confirmation.clone();
    for (digest, changed_rows) in [
        (blob_digest(b"substituted receipt"), receipt.changed_rows()),
        (
            receipt.receipt_digest().to_owned(),
            receipt.changed_rows() + 1,
        ),
    ] {
        grant.decision.confirmation =
            ConsumptionConfirmation::for_intent(intent, &digest, changed_rows).unwrap();
        grant.decision.finality_digest =
            inbox_finality_digest(intent, &grant.decision.confirmation);
        assert!(matches!(
            assess(&mut store, &grant, true, false),
            Err(CombinedOperatorError::DecisionUnconfirmed)
        ));
        assert_unaccepted();
    }
    grant.decision.confirmation = receipt;
    grant.decision.finality_digest = inbox_finality_digest(intent, &grant.decision.confirmation);

    // A complete, readable bundle with the right pins can still be unoriginal.
    // Native preflight rejects the mismatch before consulting the verifier.
    let ProposedOutcome::Succeeded { outputs, .. } = grant.decision.bundle.proposal() else {
        panic!("fixture must propose both materializations")
    };
    let mut outputs = outputs.clone();
    outputs[0].coverage = Coverage::Materialized(
        fixture
            .artifacts
            .install(&b"substituted output"[..], OUTPUT_BYTES, deadline())
            .unwrap(),
    );
    let substitute = ResultBundle::new(
        WS,
        ProposedOutcome::Succeeded {
            returned: None,
            checks: vec![],
            outputs,
        },
    )
    .unwrap();
    let original = std::mem::replace(&mut grant.decision.bundle, substitute.clone());
    assert!(matches!(
        assess(&mut store, &grant, false, false),
        Err(CombinedOperatorError::DecisionUnconfirmed)
    ));
    assert_unaccepted();
    grant.decision.bundle = original;

    let lost_reply = case == ProvenanceCase::ReconcileLostReply;
    assert_eq!(
        assess(&mut store, &grant, true, lost_reply),
        if lost_reply {
            Err(CombinedOperatorError::DecisionUnconfirmed)
        } else {
            Ok(())
        }
    );
    // Only passive history supplies the receipt, including when no reply arrived.
    let observer = SqliteTaskStore::open_read_only(&native_path).unwrap();
    let accepted = observer
        .lookup_combined_reconciliation(&plan.id)
        .unwrap()
        .expect("combined reconciliation committed")
        .result;
    assert_eq!(
        accepted.receipt,
        plan.assert_accepted(&fixture, &inbox, &commit)
    );
    let fence = &accepted.receipt.completion.fence;
    assert_eq!(fence, &original_fence);
    assert_eq!(fence.attempt, held.hold.summary.attempt);
    assert_eq!(fence.epoch, held.hold.summary.epoch);
    assert_eq!(fence.worker_incarnation, fixture.worker);
    assert_eq!(fence.deployment, grant.decision.authority);
    assert!(accepted.resolution_generation > held.hold.summary.generation);
    assert!(store.lookup_hold_release(&plan.id).unwrap().is_none());

    if !lost_reply {
        assert_denied(&mut store, &mut grant);
        let replay =
            |store: &mut SqliteTaskStore, grant: &PeerCombinedReconciliationGrant, byte_limit| {
                exchange(&selected(), &mut |stream| {
                    serve_one(
                        stream,
                        grant,
                        store,
                        &mut OriginalEvidenceVerifier(no_verify),
                        &fixture.artifacts,
                        byte_limit,
                        deadline(),
                    )
                    .unwrap();
                })
            };
        // The same budget that prevented fresh acceptance cannot block replay.
        assert_eq!(replay(&mut store, &grant, 1), Ok(()));
        let finality = std::mem::replace(
            &mut grant.decision.finality_digest,
            blob_digest(b"different finality"),
        );
        assert_eq!(
            replay(&mut store, &grant, OUTPUT_BYTES),
            Err(CombinedOperatorError::DecisionUnconfirmed)
        );
        grant.decision.finality_digest = finality;
    }
    let request = grant.decision;

    let assert_history = |observer: &SqliteTaskStore| {
        let CombinedReconciliationRecord {
            request: retained,
            result,
        } = observer
            .lookup_combined_reconciliation(&plan.id)
            .unwrap()
            .expect("original invocation must retain the combined decision");
        assert_eq!(retained.authority, request.authority);
        assert_eq!(retained.hold, request.hold);
        assert_eq!(retained.contract_digest, request.contract_digest);
        assert_eq!(retained.actor, request.actor);
        assert_eq!(retained.reason, request.reason);
        assert_eq!(retained.commit, request.commit);
        assert_eq!(retained.finality_digest, request.finality_digest);
        assert_eq!(retained.confirmation, request.confirmation);
        assert_eq!(
            retained.bundle.canonical_bytes(),
            request.bundle.canonical_bytes()
        );
        assert_eq!(result, accepted);
        assert!(
            observer
                .lookup_consumption_reconciliation(&plan.id)
                .unwrap()
                .is_none()
        );
    };
    // A read-only connection must suffice for both a hit and exact misses.
    assert_history(&observer);
    for other in [
        InvocationId {
            run: "other-run".into(),
            ..plan.id.clone()
        },
        InvocationId {
            revision: "other-revision".into(),
            ..plan.id.clone()
        },
        overlapping[0].clone(),
    ] {
        assert!(
            observer
                .lookup_combined_reconciliation(&other)
                .unwrap()
                .is_none()
        );
    }

    for id in &overlapping {
        assert!(store.claim(id, &fixture.worker, LEASE).unwrap().is_some());
    }
    if lost_reply {
        return;
    }
    store.deactivate().unwrap();
    let restored_path = fixture.root.join("reconciled-combined-restored.sqlite");
    // A well-formed digest is not enough: the provenance must still be bound
    // to this attempt, contract and bundle before restore publishes a copy.
    let source = rusqlite::Connection::open(&native_path).unwrap();
    let binding: String = source
        .query_row(
            "SELECT binding_digest FROM combined_output_provenance WHERE attempt = ?1",
            [&original_fence.attempt],
            |row| row.get(0),
        )
        .unwrap();
    let set_binding = |digest: &str| {
        assert_eq!(
            source
                .execute(
                    "UPDATE combined_output_provenance SET binding_digest = ?1 WHERE attempt = ?2",
                    [digest, &original_fence.attempt],
                )
                .unwrap(),
            1
        );
    };
    set_binding(&blob_digest(b"wrong provenance binding"));
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&native_path, &restored_path),
        Err(CommandError::Format)
    ));
    assert!(!restored_path.exists());
    let set_provenance = |bundle: &ResultBundle, digest: &str| {
        assert_eq!(
            source
                .execute(
                    "UPDATE combined_output_provenance SET bundle = ?1, binding_digest = ?2 WHERE attempt = ?3",
                    rusqlite::params![bundle.canonical_bytes(), digest, &original_fence.attempt],
                )
                .unwrap(),
            1
        );
    };
    let substitute_binding = blob_digest(
        format!(
            "rustflow/combined-output-provenance/v1\0{}\0{}\0{}",
            original_fence.attempt,
            request.contract_digest,
            blob_digest(substitute.canonical_bytes())
        )
        .as_bytes(),
    );
    set_provenance(&substitute, &substitute_binding);
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&native_path, &restored_path),
        Err(CommandError::Format)
    ));
    assert!(!restored_path.exists());
    set_provenance(&request.bundle, &binding);
    let mut restored = SqliteTaskStore::restore_inactive(&native_path, &restored_path).unwrap();
    let inactive_observer = SqliteTaskStore::open_read_only(&restored_path).unwrap();
    assert_history(&inactive_observer);
    assert_eq!(
        restored.lookup(&commit).unwrap(),
        Some(accepted.receipt.clone())
    );
    assert_eq!(
        restored
            .lookup_bundle(&commit)
            .unwrap()
            .unwrap()
            .canonical_bytes(),
        request.bundle.canonical_bytes()
    );
    assert_eq!(
        restored
            .consumed_input(intent.scope(), &fixture.exact[0])
            .unwrap()
            .as_deref(),
        Some(commit.as_str())
    );
    assert!(restored.inspect_hold(&plan.id).unwrap().is_none());
    let no_verify = |_: &ReconcileCombinedConsumption| -> bool { panic!("must not verify replay") };
    assert!(
        restored
            .reconcile_combined_consumption(
                &request,
                no_verify,
                &fixture.artifacts,
                OUTPUT_BYTES,
                deadline(),
            )
            .is_err()
    );

    let new_deployment = restored.activate_restored().unwrap();
    assert_ne!(new_deployment, request.authority);
    assert!(matches!(
        inactive_observer.lookup_combined_reconciliation(&plan.id),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
    let current = SqliteTaskStore::open_read_only(&restored_path).unwrap();
    assert_history(&current);

    // Damage separately retained evidence after restore and activation have
    // validated it. The point read must reject corruption, not report a miss.
    let corrupt = rusqlite::Connection::open(&restored_path).unwrap();
    let change_audit = |digest: &str| {
        let rows = corrupt
            .execute(
                "UPDATE consumption_reconciliation SET audit_digest = ?1 WHERE commit_id = ?2",
                [digest, &commit],
            )
            .unwrap();
        assert_eq!(rows, 1);
    };
    change_audit(&blob_digest(b"corrupt combined audit"));
    assert!(matches!(
        current.lookup_combined_reconciliation(&plan.id),
        Err(CommandError::Format)
    ));
    change_audit(
        &request
            .validate(
                &request.authority,
                &held.hold,
                held.dispatch_gate,
                &held.contract,
            )
            .unwrap()
            .audit_digest(accepted.resolution_generation)
            .unwrap(),
    );
    assert_history(&current);
    assert_eq!(
        corrupt
            .execute("DELETE FROM consumed_input WHERE commit_id = ?1", [&commit])
            .unwrap(),
        fixture.exact.len()
    );
    assert!(matches!(
        current.lookup_combined_reconciliation(&plan.id),
        Err(CommandError::Format)
    ));
    assert_eq!(inbox.effect_count().unwrap(), 1);
}

#[test]
fn combined_reconciliation_history_excludes_legacy_reconciliation() {
    let (fixture, mut store) = Fixture::new();
    let id = fixture.submit(&mut store);
    let mut destination = Destination::new(&fixture, true);
    let selection = store.plan_capture_inputs(&fixture.request()).unwrap();
    let intent = ProtectedConsumptionIntent::for_selection(&selection, OPERATION).unwrap();
    let declaration = protected_admission(&selection, OPERATION, fixture.writes.clone()).unwrap();
    assert!(
        store
            .claim_protected(&id, &fixture.worker, LEASE, &declaration)
            .unwrap()
            .is_some()
    );
    // Stop after the lost apply acknowledgement, before dispatch can recover it.
    assert!(
        destination
            .apply_once(&intent, &selection, &fixture.writes)
            .is_none()
    );
    assert_eq!(store.cancel(&id).unwrap(), Cancellation::HeldForRecovery);
    let HeldLookup::Confirmed { held, confirmation } =
        lookup_held(&store, &mut destination, &id).unwrap()
    else {
        panic!("legacy destination must retain its original receipt");
    };
    let request = ReconcileConsumption {
        authority: store.deployment().clone(),
        held: *held,
        confirmation: *confirmation,
        actor: StableKey::new("legacy-operator").unwrap(),
        reason: StableKey::new("accept-legacy-receipt").unwrap(),
        commit: StableKey::new("legacy-reconciled").unwrap(),
    };
    let accepted =
        reconcile_held(&mut store, &mut destination, &request, |r| r == &request).unwrap();
    let observer = SqliteTaskStore::open_read_only(&fixture.root.join("coord.sqlite")).unwrap();
    assert_eq!(
        observer
            .lookup_consumption_reconciliation(&id)
            .unwrap()
            .unwrap()
            .result,
        accepted
    );
    assert!(
        observer
            .lookup_combined_reconciliation(&id)
            .unwrap()
            .is_none()
    );
}

#[test]
fn combined_hold_inspection_does_not_classify_legacy_consumption() {
    let (fixture, mut store) = Fixture::new();
    let id = fixture.submit(&mut store);
    let mut destination = Destination::new(&fixture, false);
    assert_eq!(
        fixture
            .dispatch(&mut store, &mut destination, &id, LEASE)
            .unwrap(),
        DispatchResult::Uncertain
    );
    assert_eq!(store.cancel(&id).unwrap(), Cancellation::HeldForRecovery);
    assert!(matches!(
        lookup_held(&fixture.reopen(), &mut destination, &id).unwrap(),
        HeldLookup::Unresolved(_)
    ));
    assert!(
        fixture
            .reopen()
            .inspect_combined_consumption_hold(&id)
            .unwrap()
            .is_none()
    );
}

enum ProvenanceReply {
    Normal,
    Lost,
    Replay,
}

/// Wrap real native commands with fault injection at the acknowledgment boundary.
struct NativeAckFault {
    store: SqliteTaskStore,
    lost: Option<LostAck>,
    commit: Option<String>,
    reserved: Option<Fence>,
    provenance_reply: ProvenanceReply,
    provenance_attempted: bool,
}

impl NativeAckFault {
    fn new(store: SqliteTaskStore, lost: Option<LostAck>) -> Self {
        Self {
            store,
            lost,
            commit: None,
            reserved: None,
            provenance_reply: ProvenanceReply::Normal,
            provenance_attempted: false,
        }
    }
}

impl TaskCommands for NativeAckFault {
    type Error = CommandError;
    fn deployment(&self) -> &Deployment {
        self.store.deployment()
    }
    fn register_worker(&mut self, _: &str) -> Result<String, CommandError> {
        unreachable!()
    }
    fn submit(&mut self, _: &Invocation) -> Result<(), CommandError> {
        unreachable!()
    }
    fn ready(&self, _: Option<&InvocationId>, _: u32) -> Result<ReadyPage, CommandError> {
        unreachable!()
    }
    fn expired(&self, _: u32) -> Result<Vec<InvocationId>, CommandError> {
        unreachable!()
    }
    fn claim(
        &mut self,
        _: &InvocationId,
        _: &str,
        _: u32,
    ) -> Result<Option<Admission>, CommandError> {
        unreachable!()
    }
    fn renew(&mut self, _: &Fence, _: u32) -> Result<i64, CommandError> {
        unreachable!()
    }
    fn recover_expired(&mut self, _: &InvocationId) -> Result<Recovery, CommandError> {
        unreachable!()
    }
    fn cancel(&mut self, _: &InvocationId) -> Result<Cancellation, CommandError> {
        unreachable!()
    }
    fn complete(&mut self, _: &Completion) -> Result<Receipt, CommandError> {
        unreachable!()
    }
    fn lookup(&self, _: &str) -> Result<Option<Receipt>, CommandError> {
        panic!("combined dispatch must not fall back to native receipt lookup")
    }
}

impl CombinedPlanMatching for NativeAckFault {
    fn match_combined_plan(
        &self,
        binding: &CombinedPlannerBinding<'_, '_>,
    ) -> Result<Option<CombinedConsumptionContract>, CommandError> {
        binding.check(&self.store)
    }
}

impl CombinedConsumptionCommands for NativeAckFault {
    fn plan_capture_inputs(
        &self,
        request: &CaptureSelectionRequest<'_>,
    ) -> Result<CaptureSelection, CommandError> {
        self.store.plan_capture_inputs(request)
    }

    fn reserve_combined_consumption(
        &mut self,
        id: &InvocationId,
        worker: &str,
        lease_ms: u32,
        request: &CaptureSelectionRequest<'_>,
        contract: &CombinedConsumptionContract,
    ) -> Result<Option<Fence>, CommandError> {
        let fence = self
            .store
            .reserve_combined_consumption(id, worker, lease_ms, request, contract)?
            .expect("fresh combined reservation");
        assert!(self.reserved.replace(fence.clone()).is_none());
        if self.lost == Some(LostAck::Reservation) {
            Err(Rejection::Stale.into())
        } else {
            Ok(Some(fence))
        }
    }

    fn authorize_gated_dispatch(&mut self, fence: &Fence) -> Result<bool, CommandError> {
        assert_ne!(
            self.lost,
            Some(LostAck::Reservation),
            "authorization called after lost reservation"
        );
        assert!(self.store.authorize_gated_dispatch(fence)?);
        if self.lost == Some(LostAck::Authorization) {
            Err(Rejection::Stale.into())
        } else {
            Ok(true)
        }
    }

    fn record_combined_output_provenance(
        &mut self,
        fence: &Fence,
        bundle: &ResultBundle,
    ) -> Result<bool, CommandError> {
        assert_eq!(self.reserved.as_ref(), Some(fence));
        assert!(!self.provenance_attempted, "provenance recording retried");
        self.provenance_attempted = true;
        let mut record = || {
            CombinedConsumptionCommands::record_combined_output_provenance(
                &mut self.store,
                fence,
                bundle,
            )
        };
        assert!(record()?);
        match self.provenance_reply {
            ProvenanceReply::Normal => Ok(true),
            ProvenanceReply::Lost => Err(Rejection::Stale.into()),
            // Deliver the native non-fresh acknowledgment, not the first one.
            ProvenanceReply::Replay => record(),
        }
    }

    fn complete_local_combined_consumption(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
        confirmation: &ConsumptionConfirmation,
        verify: impl FnOnce(&ConsumptionConfirmation) -> Result<(), Error>,
        artifacts: &LocalArtifacts,
        byte_limit: u64,
        deadline: Instant,
    ) -> Result<Receipt, CommandError> {
        assert_eq!(
            self.lost,
            Some(LostAck::Completion),
            "unexpected native completion"
        );
        assert!(self.provenance_attempted, "completion preceded provenance");
        assert!(
            self.commit.replace(completion.commit.clone()).is_none(),
            "native acceptance retried"
        );
        self.store.complete_local_combined_consumption(
            completion,
            bundle,
            confirmation,
            verify,
            artifacts,
            byte_limit,
            deadline,
        )?;
        Err(Rejection::Stale.into())
    }
}
