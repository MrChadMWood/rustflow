use flow_model::{
    identity::blob_digest,
    native_consumption::ProtectedConsumptionIntent,
    native_dispatch_gate::DispatchGateSealRecord,
    native_hold::{HoldDetails, HoldReason, HoldSummary},
    native_non_start::{
        GatedConsumptionPins, NonStartEligibilityRequest, validate_non_start_eligibility,
    },
    native_task::{Deployment, Invocation, InvocationId, LossPolicy},
    protected_admission::{StableKey, WriteScope, WriteSet},
};
use serde_json::json;

fn key(value: &str) -> StableKey {
    StableKey::new(value).unwrap()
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
