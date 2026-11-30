use flow_model::{
    identity::blob_digest,
    native_hold::{HoldDetails, HoldReason, HoldSummary, StoppedAndAssessed},
    native_task::{Deployment, InvocationId},
    protected_admission::{StableKey, WriteScope, WriteSet},
};

#[test]
fn release_request_requires_exact_bounded_control_plane_references() {
    let key = |value| StableKey::new(value).unwrap();
    let valid = StoppedAndAssessed {
        deployment: Deployment {
            namespace: "workspace".into(),
            incarnation: "incarnation".into(),
        },
        hold: HoldDetails {
            summary: HoldSummary {
                invocation: InvocationId {
                    run: "run".into(),
                    revision: "rev".into(),
                    task: "task".into(),
                },
                attempt: "attempt".into(),
                epoch: 1,
                generation: 42,
                reason: HoldReason::AcceptedFailure {
                    commit: "failed".into(),
                },
            },
            writes: WriteSet::new(key("workspace"), &[WriteScope::Resource(key("target"))])
                .unwrap(),
        },
        actor: key("operator"),
        reason: key("destination-quiesced"),
        evidence: blob_digest(b"assessment"),
    };
    assert!(valid.is_valid());
    let mutations: [fn(&mut StoppedAndAssessed); 7] = [
        |r| r.deployment.namespace = "other".into(),
        |r| r.deployment.incarnation.clear(),
        |r| r.hold.summary.invocation.task.clear(),
        |r| r.hold.summary.attempt.clear(),
        |r| r.hold.summary.generation = 0,
        |r| {
            r.hold.summary.reason = HoldReason::AcceptedFailure {
                commit: "bad commit".into(),
            }
        },
        |r| r.evidence = "unverified assessment text".into(),
    ];
    for change in mutations {
        let mut malformed = valid.clone();
        change(&mut malformed);
        assert!(!malformed.is_valid());
    }
}
