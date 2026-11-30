use flow_model::{
    native_hold::{
        HeldResolutionAction::{Abandon, KeepHeld},
        HeldResolutionDecision::{Conflict, Invalid, Record, Retained, Stale},
        HeldResolutionRequest, HeldResolutionState, HoldDetails, HoldReason, HoldSummary,
        blocks_hold_replacement, decide_held_resolution,
    },
    native_task::{Deployment, InvocationId},
    protected_admission::{StableKey, WriteScope, WriteSet},
};

fn key(value: &str) -> StableKey {
    StableKey::new(value).unwrap()
}

fn request() -> HeldResolutionRequest {
    HeldResolutionRequest {
        authority: Deployment {
            namespace: "space".into(),
            incarnation: "live".into(),
        },
        hold: HoldDetails {
            summary: HoldSummary {
                invocation: InvocationId {
                    run: "run".into(),
                    revision: "rev".into(),
                    task: "load".into(),
                },
                attempt: "original".into(),
                epoch: 1,
                generation: 7,
                reason: HoldReason::PriorDispatchUnresolved,
            },
            writes: WriteSet::new(
                key("space"),
                &[
                    WriteScope::Resource(key("target")),
                    WriteScope::Resource(key("catalog")),
                ],
            )
            .unwrap(),
        },
        action: KeepHeld,
        actor: key("operator"),
        reason: key("effects-uncertain"),
    }
}

#[test]
fn exact_hold_and_active_authority_are_required_for_new_audit() {
    let req = request();
    let mut state = HeldResolutionState {
        active_authority: Some(&req.authority),
        live_hold: Some(&req.hold),
        kept: None,
        abandoned: None,
    };
    assert_eq!(decide_held_resolution(&req, &state), Record);
    let mut changed = req.clone();
    changed.hold.writes =
        WriteSet::new(key("space"), &[WriteScope::Resource(key("target"))]).unwrap();
    assert_eq!(decide_held_resolution(&changed, &state), Stale);
    changed = req.clone();
    changed.hold.summary.generation += 1;
    assert_eq!(decide_held_resolution(&changed, &state), Stale);
    changed.hold.summary.reason = HoldReason::AcceptedFailure {
        commit: "invalid commit".into(),
    };
    assert_eq!(decide_held_resolution(&changed, &state), Invalid);
    state.active_authority = None;
    assert_eq!(decide_held_resolution(&req, &state), Stale);
}

#[test]
fn keep_can_precede_abandon_but_replay_cannot_unabandon() {
    let keep = request();
    let abandon = HeldResolutionRequest {
        action: Abandon,
        reason: key("abandon-work"),
        ..keep.clone()
    };
    let mut state = HeldResolutionState {
        active_authority: Some(&keep.authority),
        live_hold: Some(&keep.hold),
        kept: Some(&keep),
        abandoned: None,
    };
    assert_eq!(decide_held_resolution(&abandon, &state), Record);
    state.abandoned = Some(&abandon);
    assert_eq!(decide_held_resolution(&keep, &state), Retained);
    assert_eq!(decide_held_resolution(&abandon, &state), Retained);
    let changed = HeldResolutionRequest {
        actor: key("other"),
        ..abandon.clone()
    };
    assert_eq!(decide_held_resolution(&changed, &state), Conflict);
    state.kept = None;
    assert_eq!(decide_held_resolution(&keep, &state), Conflict);
    assert!(!blocks_hold_replacement(&keep, &keep.hold.summary));
    let mut current = keep.hold.summary.clone();
    current.reason = HoldReason::CancelledAfterAdmission;
    assert!(blocks_hold_replacement(&abandon, &current));
    current.generation += 1;
    assert!(!blocks_hold_replacement(&abandon, &current));
}

#[test]
fn reconciliation_or_transfer_first_prevents_fresh_decision() {
    let mut req = request();
    req.action = Abandon;
    let mut state = HeldResolutionState {
        active_authority: Some(&req.authority),
        live_hold: None,
        kept: None,
        abandoned: None,
    };
    assert_eq!(decide_held_resolution(&req, &state), Stale);
    state.abandoned = Some(&req);
    assert_eq!(decide_held_resolution(&req, &state), Retained);
    let fresh = Deployment {
        incarnation: "restored".into(),
        ..req.authority.clone()
    };
    state.active_authority = Some(&fresh);
    assert_eq!(decide_held_resolution(&req, &state), Stale);
    assert!(blocks_hold_replacement(&req, &req.hold.summary));
}

#[test]
fn an_accepted_failure_remains_the_exact_outcome_for_both_actions() {
    let mut req = request();
    req.hold.summary.reason = HoldReason::AcceptedFailure {
        commit: "failed-once".into(),
    };
    let state = HeldResolutionState {
        active_authority: Some(&req.authority),
        live_hold: Some(&req.hold),
        kept: None,
        abandoned: None,
    };
    let original = req.hold.clone();
    for action in [KeepHeld, Abandon] {
        let decision = HeldResolutionRequest {
            action,
            ..req.clone()
        };
        assert_eq!(decide_held_resolution(&decision, &state), Record);
        let mut changed = decision;
        changed.hold.summary.reason = HoldReason::AcceptedFailure {
            commit: "another-failure".into(),
        };
        assert_eq!(decide_held_resolution(&changed, &state), Stale);
    }
    assert_eq!(state.live_hold, Some(&original));
}
