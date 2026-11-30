use flow_model::{
    identity::blob_digest,
    native_consumption::ProtectedConsumptionIntent,
    native_dispatch_gate::{DispatchGate, DispatchGateSealRecord},
    native_hold::{HoldDetails, HoldReason, HoldSummary},
    native_non_start::{
        GatedConsumptionPins, NonStartEligibilityRequest, validate_non_start_eligibility,
    },
    native_repeat::{
        DeliberateRepeatRequest, HeldRepeatOriginal, RepeatReservationState, RepeatRisk,
        validate_deliberate_repeat, validate_deliberate_repeat_reservation,
    },
    native_task::{Deployment, Invocation, InvocationId, LossPolicy},
    protected_admission::{StableKey, WriteScope, WriteSet},
};
use serde_json::json;

fn key(value: &str) -> StableKey {
    StableKey::new(value).unwrap()
}

#[test]
fn repeat_reservation_requires_unused_audit_and_live_exact_state() {
    let f = Fixture::new();
    let decision = f.repeat_request();
    let state = || RepeatReservationState {
        active_authority: &decision.authority,
        retained: &decision,
        original: Some(f.held_repeat()),
        replacement: f.replacement(),
        replacement_ready_unclaimed: true,
        original_owns_complete_keys: true,
        original_is_replacement: false,
        decision_used: false,
    };
    let check = |state: RepeatReservationState<'_>| {
        validate_deliberate_repeat_reservation(
            &decision,
            &state,
            &f.intent,
            &f.seal.original.writes,
        )
    };
    assert_eq!(check(state()), Ok(()));
    let mut changed_authority = decision.authority.clone();
    changed_authority.incarnation = "fresh-restore".into();
    let mut changed_decision = decision.clone();
    changed_decision.reason = key("another-reason");
    for invalid in [
        RepeatReservationState {
            active_authority: &changed_authority,
            ..state()
        },
        RepeatReservationState {
            retained: &changed_decision,
            ..state()
        },
        RepeatReservationState {
            original: None,
            ..state()
        },
        RepeatReservationState {
            decision_used: true,
            ..state()
        },
        RepeatReservationState {
            replacement_ready_unclaimed: false,
            ..state()
        },
        RepeatReservationState {
            original_owns_complete_keys: false,
            ..state()
        },
        RepeatReservationState {
            original_is_replacement: true,
            ..state()
        },
    ] {
        assert!(check(invalid).is_err());
    }
    let changed_intent = intent("warehouse-v2", "load", &[1, 2]);
    assert!(
        validate_deliberate_repeat_reservation(
            &decision,
            &state(),
            &changed_intent,
            &f.seal.original.writes
        )
        .is_err()
    );
    let partial = WriteSet::new(key("space"), &[WriteScope::Resource(key("warehouse"))]).unwrap();
    assert!(
        validate_deliberate_repeat_reservation(&decision, &state(), &f.intent, &partial).is_err()
    );
}

#[test]
fn repeat_reservation_binds_accepted_failure_without_authorizing_dispatch() {
    use flow_model::native_dispatch_gate::{GateCommand, GateDecision, decide};

    let mut f = Fixture::new();
    f.seal.original.summary.reason = HoldReason::AcceptedFailure {
        commit: "prior-failure".into(),
    };
    let decision = f.repeat_request();
    let mut state = RepeatReservationState {
        active_authority: &decision.authority,
        retained: &decision,
        original: Some(f.held_repeat()),
        replacement: f.replacement(),
        replacement_ready_unclaimed: true,
        original_owns_complete_keys: true,
        original_is_replacement: false,
        decision_used: false,
    };
    let check = |state: &_| {
        validate_deliberate_repeat_reservation(&decision, state, &f.intent, &f.seal.original.writes)
    };
    assert_eq!(check(&state), Ok(()));
    let mut altered = f.seal.original.clone();
    altered.summary.reason = HoldReason::AcceptedFailure {
        commit: "other-failure".into(),
    };
    state.original = Some(HeldRepeatOriginal {
        hold: &altered,
        ..f.held_repeat()
    });
    assert!(check(&state).is_err());

    // Model the use committing; neither replay of the reservation nor replay
    // of authorization is a new grant. No backend transition is exercised here.
    state.original = Some(f.held_repeat());
    state.decision_used = true;
    assert!(check(&state).is_err());
    assert_eq!(
        decide(Some(DispatchGate::Reserved), GateCommand::Authorize),
        GateDecision::Advance(DispatchGate::Authorized)
    );
    assert_eq!(
        decide(Some(DispatchGate::Authorized), GateCommand::Authorize),
        GateDecision::Retained
    );
}

fn intent(target_incarnation: &str, operation: &str, inputs: &[u8]) -> ProtectedConsumptionIntent {
    serde_json::from_value(json!({
        "scope": {"namespace":"space", "consumer":"loader", "target":"warehouse",
                  "target_incarnation":target_incarnation, "generation":1},
        "operation":operation, "selection":blob_digest(b"cut"),
        "inputs":inputs.iter().map(|i| format!("materialization:{}", blob_digest(&[*i]))).collect::<Vec<_>>(),
    })).unwrap()
}

struct Fixture {
    request: NonStartEligibilityRequest,
    seal: DispatchGateSealRecord,
    original: Invocation,
    replacement: Invocation,
    intent: ProtectedConsumptionIntent,
    binding: String,
}

impl Fixture {
    fn new() -> Self {
        let intent = intent("warehouse-v1", "load", &[1, 2]);
        let original = Invocation {
            id: InvocationId {
                run: "old-run".into(),
                revision: "rev".into(),
                task: "load".into(),
            },
            definition: blob_digest(b"definition"),
            inputs: intent.selection_digest().into(),
            output_contract: intent.contract_digest(),
            loss_policy: LossPolicy::Hold,
        };
        let mut replacement = original.clone();
        replacement.id.run = "new-run".into();
        let authority = Deployment {
            namespace: "space".into(),
            incarnation: "current".into(),
        };
        Self {
            request: NonStartEligibilityRequest {
                authority,
                original: original.id.clone(),
                replacement: replacement.id.clone(),
                attempt: key("attempt"),
                hold_generation: 3,
                actor: key("operator"),
                reason: key("reopen-exact"),
            },
            seal: DispatchGateSealRecord {
                authority: Deployment {
                    namespace: "space".into(),
                    incarnation: "historical".into(),
                },
                original: HoldDetails {
                    summary: HoldSummary {
                        invocation: original.id.clone(),
                        attempt: "attempt".into(),
                        epoch: 1,
                        generation: 3,
                        reason: HoldReason::CancelledAfterAdmission,
                    },
                    writes: WriteSet::new(
                        key("space"),
                        &[
                            WriteScope::Resource(key("warehouse")),
                            WriteScope::Resource(key("catalog")),
                        ],
                    )
                    .unwrap(),
                },
                actor: key("sealer"),
                reason: key("never-authorized"),
            },
            original,
            replacement,
            binding: intent.binding_pin().unwrap(),
            intent,
        }
    }

    fn original(&self) -> GatedConsumptionPins<'_> {
        GatedConsumptionPins {
            invocation: &self.original,
            intent: &self.intent,
            writes: &self.seal.original.writes,
            protected_binding: &self.binding,
        }
    }

    fn replacement(&self) -> GatedConsumptionPins<'_> {
        GatedConsumptionPins {
            invocation: &self.replacement,
            ..self.original()
        }
    }

    fn validate(&self, replacement: GatedConsumptionPins<'_>) -> Result<(), flow_model::Error> {
        validate_non_start_eligibility(&self.request, &self.seal, &self.original(), &replacement)
    }
}

#[test]
fn exact_replacement_can_bind_a_historical_seal() {
    let f = Fixture::new();
    assert_eq!(f.validate(f.replacement()), Ok(()));
}

#[test]
fn target_replacement_regrouping_and_partial_scope_are_refused() {
    let f = Fixture::new();
    for altered in [
        intent("warehouse-v2", "load", &[1, 2]),
        intent("warehouse-v1", "load", &[2]),
        intent("warehouse-v1", "another", &[1, 2]),
    ] {
        let binding = altered.binding_pin().unwrap();
        let mut invocation = f.replacement.clone();
        invocation.output_contract = altered.contract_digest();
        assert!(
            f.validate(GatedConsumptionPins {
                invocation: &invocation,
                intent: &altered,
                protected_binding: &binding,
                ..f.replacement()
            })
            .is_err()
        );
    }
    let writes = WriteSet::new(key("space"), &[WriteScope::Resource(key("warehouse"))]).unwrap();
    assert!(
        f.validate(GatedConsumptionPins {
            writes: &writes,
            ..f.replacement()
        })
        .is_err()
    );
    assert!(
        f.validate(GatedConsumptionPins {
            protected_binding: "different",
            ..f.replacement()
        })
        .is_err()
    );
}

#[test]
fn a_changed_replacement_or_stale_seal_identity_is_refused() {
    let mut f = Fixture::new();
    for replacement in [
        Invocation {
            definition: blob_digest(b"new definition"),
            ..f.replacement.clone()
        },
        Invocation {
            id: f.original.id.clone(),
            ..f.replacement.clone()
        },
        Invocation {
            loss_policy: LossPolicy::RetrySafe,
            ..f.replacement.clone()
        },
    ] {
        assert!(
            f.validate(GatedConsumptionPins {
                invocation: &replacement,
                ..f.replacement()
            })
            .is_err()
        );
    }
    f.request.hold_generation += 1;
    assert!(f.validate(f.replacement()).is_err());
    f.request.hold_generation -= 1;
    f.request.attempt = key("different-attempt");
    assert!(f.validate(f.replacement()).is_err());
    f.request.attempt = key("attempt");
    f.seal.original.summary.reason = HoldReason::AcceptedFailure {
        commit: "commit".into(),
    };
    assert!(f.validate(f.replacement()).is_err());
}

impl Fixture {
    fn repeat_request(&self) -> DeliberateRepeatRequest {
        DeliberateRepeatRequest {
            authority: self.request.authority.clone(),
            original: self.seal.original.clone(),
            replacement: self.replacement.id.clone(),
            actor: key("repeat-operator"),
            reason: key("explicit-repair"),
            risk: RepeatRisk::AcceptPossibleOverlapAndDuplicateEffects,
        }
    }

    fn held_repeat(&self) -> HeldRepeatOriginal<'_> {
        HeldRepeatOriginal {
            authority: &self.request.authority,
            hold: &self.seal.original,
            gate: Some(DispatchGate::Authorized),
            pins: self.original(),
        }
    }
}

#[test]
fn deliberate_repeat_requires_retained_authorization_not_non_start() {
    let mut f = Fixture::new();
    for reason in [
        HoldReason::PriorDispatchUnresolved,
        HoldReason::CancelledAfterAdmission,
        HoldReason::AcceptedFailure {
            commit: "failed-commit".into(),
        },
    ] {
        f.seal.original.summary.reason = reason;
        let request = f.repeat_request();
        assert_eq!(
            validate_deliberate_repeat(&request, &f.held_repeat(), &f.replacement()),
            Ok(())
        );
        for gate in [
            None,
            Some(DispatchGate::Reserved),
            Some(DispatchGate::SealedWithoutAuthorization),
        ] {
            let original = HeldRepeatOriginal {
                gate,
                ..f.held_repeat()
            };
            assert!(validate_deliberate_repeat(&request, &original, &f.replacement()).is_err());
        }
    }
}

#[test]
fn deliberate_repeat_binds_exact_hold_and_incarnation() {
    let f = Fixture::new();
    let mut request = f.repeat_request();
    let validate =
        |request: &_| validate_deliberate_repeat(request, &f.held_repeat(), &f.replacement());
    request.authority.incarnation = "restored".into();
    assert!(validate(&request).is_err());
    request = f.repeat_request();
    request.original.summary.generation += 1;
    assert!(validate(&request).is_err());
    request = f.repeat_request();
    request.original.summary.epoch += 1;
    assert!(validate(&request).is_err());
    request = f.repeat_request();
    request.authority.namespace = "other-space".into();
    assert!(validate(&request).is_err());
    request = f.repeat_request();
    request.original.summary.attempt = "other-attempt".into();
    assert!(validate(&request).is_err());
    request = f.repeat_request();
    request.original.summary.reason = HoldReason::PriorDispatchUnresolved;
    assert!(validate(&request).is_err());
    request = f.repeat_request();
    request.replacement.run = "other-run".into();
    assert!(validate(&request).is_err());
}

#[test]
fn deliberate_repeat_cannot_change_destination_inputs_or_reduce_write_scopes() {
    let f = Fixture::new();
    let request = f.repeat_request();
    let validate = |replacement: GatedConsumptionPins<'_>| {
        validate_deliberate_repeat(&request, &f.held_repeat(), &replacement)
    };
    for altered in [
        intent("warehouse-v2", "load", &[1, 2]),
        intent("warehouse-v1", "load", &[2]),
    ] {
        let binding = altered.binding_pin().unwrap();
        let mut invocation = f.replacement.clone();
        invocation.output_contract = altered.contract_digest();
        assert!(
            validate(GatedConsumptionPins {
                invocation: &invocation,
                intent: &altered,
                protected_binding: &binding,
                ..f.replacement()
            })
            .is_err()
        );
    }
    let writes = WriteSet::new(key("space"), &[WriteScope::Resource(key("warehouse"))]).unwrap();
    assert!(
        validate(GatedConsumptionPins {
            writes: &writes,
            ..f.replacement()
        })
        .is_err()
    );
    assert!(
        validate(GatedConsumptionPins {
            protected_binding: "different",
            ..f.replacement()
        })
        .is_err()
    );
}

#[test]
fn deliberate_repeat_rejects_self_trigger_and_changed_definition_even_when_named() {
    let f = Fixture::new();
    for replacement in [
        f.original.clone(),
        Invocation {
            id: InvocationId {
                run: "trigger-run-v1:synthetic".into(),
                ..f.replacement.id.clone()
            },
            ..f.replacement.clone()
        },
        Invocation {
            definition: blob_digest(b"changed"),
            ..f.replacement.clone()
        },
    ] {
        let mut request = f.repeat_request();
        request.replacement = replacement.id.clone();
        let pins = GatedConsumptionPins {
            invocation: &replacement,
            ..f.replacement()
        };
        assert!(validate_deliberate_repeat(&request, &f.held_repeat(), &pins).is_err());
    }
}
