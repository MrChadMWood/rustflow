use super::*;
use flow_model::{
    native_consumption::CombinedConsumptionContract,
    native_dispatch_gate::DispatchGate,
    native_task::{Admission, Deployment, Fence, ReadyPage, Receipt, Rejection},
};
use flow_runtime::{
    combined_consumption::{CombinedConsumptionCommands, CombinedDispatch, dispatch_combined},
    destination_inbox::InboxWriter,
};
use flow_store::destination_inbox::Inbox;

const PAYLOADS: [&[u8]; 2] = [b"loaded orders", b"order count"];
const OUTPUT_BYTES: u64 = 64;

struct Plan {
    id: InvocationId,
    slots: [EmptyOutputSlot; 2],
    outputs: MaterializedOutputContract,
    contract: CombinedConsumptionContract,
}

impl Plan {
    fn submit(fixture: &Fixture, store: &mut SqliteTaskStore) -> Self {
        let slots =
            [("loaded", "c", "d"), ("counts", "e", "f")].map(|(asset, co, bind)| EmptyOutputSlot {
                coordinate: format!("asset_coordinate:sha256:{}", co.repeat(64)),
                binding: format!("asset_binding:sha256:{}", bind.repeat(64)),
                asset: asset.into(),
            });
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
                blob_digest(b"combined definition"),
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
fn combined_dispatch_does_not_retry_after_lost_acknowledgments() {
    use LostAck::{Authorization, Completion as CompletionAck, Destination, Reservation};
    for lost in [Reservation, Authorization, Destination, CompletionAck] {
        let (fixture, mut store) = Fixture::new();
        let plan = Plan::submit(&fixture, &mut store);
        let (inbox, mut destination) = plan.destination(&fixture);
        let request = fixture.request();
        let args = || plan.args(&fixture, &request);
        destination.allow_apply = matches!(lost, Destination | CompletionAck);
        destination.lose_ack = lost == Destination;
        let mut fault = NativeAckFault {
            store,
            lost,
            commit: None,
            reserved: None,
        };
        let result = dispatch_combined(
            &mut fault,
            &mut destination,
            args(),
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
            dispatch_combined(
                &mut store,
                &mut destination,
                args(),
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

/// Discard the indicated response only after the real native command commits.
struct NativeAckFault {
    store: SqliteTaskStore,
    lost: LostAck,
    commit: Option<String>,
    reserved: Option<Fence>,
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
        if self.lost == LostAck::Reservation {
            Err(Rejection::Stale.into())
        } else {
            Ok(Some(fence))
        }
    }

    fn authorize_gated_dispatch(&mut self, fence: &Fence) -> Result<bool, CommandError> {
        assert_ne!(
            self.lost,
            LostAck::Reservation,
            "authorization called after lost reservation"
        );
        assert!(self.store.authorize_gated_dispatch(fence)?);
        if self.lost == LostAck::Authorization {
            Err(Rejection::Stale.into())
        } else {
            Ok(true)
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
            LostAck::Completion,
            "unexpected native completion"
        );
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
