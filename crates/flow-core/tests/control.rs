use flow_core::control::{ControlDecision, evaluate, evaluate_with_meter};
use flow_model::{
    Error,
    control::{ControlRule, ParentState},
};

use ControlDecision::{PrerequisiteBarrier, Satisfied, UncertaintyBarrier, Unsatisfied, Waiting};
use ParentState::{Blocked, Canceled, Failed, Skipped, Succeeded, Uncertain};

// Independent direct predicates, followed by exhaustive substitutions of every
// pending parent with each definitive terminal class. The implementation need
// not use this enumeration or allocate replacement vectors.
fn predicate(rule: ControlRule, parents: &[ParentState]) -> bool {
    match rule {
        ControlRule::AllSuccess => parents.iter().all(|state| *state == Succeeded),
        ControlRule::AllFailed => {
            !parents.is_empty() && parents.iter().all(|state| *state == Failed)
        }
        ControlRule::AllDone => parents
            .iter()
            .all(|state| matches!(state, Succeeded | Failed | Skipped | Canceled)),
        ControlRule::AllDoneMinOneSuccess => {
            parents.contains(&Succeeded)
                && parents
                    .iter()
                    .all(|state| matches!(state, Succeeded | Failed | Skipped | Canceled))
        }
        ControlRule::AllSkipped => {
            !parents.is_empty() && parents.iter().all(|state| *state == Skipped)
        }
        ControlRule::OneFailed => parents.contains(&Failed),
        ControlRule::OneDone => parents.contains(&Succeeded) || parents.contains(&Failed),
        ControlRule::NoneFailed => parents
            .iter()
            .all(|state| matches!(state, Succeeded | Skipped)),
        ControlRule::NoneSkipped => parents
            .iter()
            .all(|state| matches!(state, Succeeded | Failed)),
        ControlRule::NoneFailedMinOneSuccess => {
            parents.contains(&Succeeded)
                && parents
                    .iter()
                    .all(|state| matches!(state, Succeeded | Skipped))
        }
        ControlRule::OneSuccess => parents.contains(&Succeeded),
        ControlRule::Always => true,
    }
}

fn can_satisfy(rule: ControlRule, parents: &mut [ParentState], index: usize) -> bool {
    if index == parents.len() {
        return predicate(rule, parents);
    }
    if parents[index] != ParentState::Waiting {
        return can_satisfy(rule, parents, index + 1);
    }
    for state in [Succeeded, Failed, Skipped, Canceled] {
        parents[index] = state;
        if can_satisfy(rule, parents, index + 1) {
            parents[index] = ParentState::Waiting;
            return true;
        }
    }
    parents[index] = ParentState::Waiting;
    false
}

fn oracle(rule: ControlRule, parents: &[ParentState]) -> Result<ControlDecision, Error> {
    let valid_root = matches!(
        rule,
        ControlRule::AllSuccess | ControlRule::AllDone | ControlRule::Always
    );
    if parents.is_empty() && !valid_root {
        return Err(Error("INVALID_ROOT_CONTROL_RULE"));
    }
    if parents.contains(&Uncertain) {
        return Ok(UncertaintyBarrier);
    }
    if parents.contains(&Blocked) {
        return Ok(PrerequisiteBarrier);
    }
    if predicate(rule, parents) {
        return Ok(Satisfied);
    }
    let mut future = parents.to_vec();
    if can_satisfy(rule, &mut future, 0) {
        Ok(Waiting)
    } else {
        Ok(Unsatisfied)
    }
}

#[test]
fn all_rules_match_independent_terminal_substitution_oracle() {
    compare_with_oracle(&ControlRule::BASELINE, 2400);
}

#[test]
fn versioned_common_rules_match_independent_terminal_substitution_oracle() {
    compare_with_oracle(&ControlRule::ALL, 4800);
}

fn compare_with_oracle(rules: &[ControlRule], expected_comparisons: usize) {
    let states = [
        Succeeded,
        Failed,
        Skipped,
        Canceled,
        ParentState::Waiting,
        Blocked,
        Uncertain,
    ];
    let mut comparisons = 0;
    for length in 0..=3 {
        for mut number in 0..states.len().pow(length) {
            let mut parents = Vec::new();
            for _ in 0..length {
                parents.push(states[number % states.len()]);
                number /= states.len();
            }
            for &rule in rules {
                assert_eq!(
                    evaluate(rule, &parents),
                    oracle(rule, &parents),
                    "rule={rule:?} parents={parents:?}"
                );
                comparisons += 1;
            }
        }
    }
    assert_eq!(comparisons, expected_comparisons);
}

#[test]
fn early_success_and_always_do_not_bypass_late_barriers() {
    for rule in [ControlRule::OneSuccess, ControlRule::Always] {
        assert_eq!(
            evaluate(
                rule,
                &[Succeeded, ParentState::Waiting, Failed, Skipped, Canceled]
            ),
            Ok(Satisfied)
        );
        assert_eq!(
            evaluate(rule, &[Succeeded, Blocked]),
            Ok(PrerequisiteBarrier)
        );
        assert_eq!(
            evaluate(rule, &[Succeeded, Uncertain]),
            Ok(UncertaintyBarrier)
        );
        assert_eq!(
            evaluate(rule, &[Succeeded, Blocked, Uncertain]),
            Ok(UncertaintyBarrier)
        );
    }
    assert_eq!(
        evaluate(ControlRule::NoneFailedMinOneSuccess, &[Succeeded, Canceled]),
        Ok(Unsatisfied)
    );
    assert_eq!(
        evaluate(ControlRule::AllSuccess, &[Failed, ParentState::Waiting]),
        Ok(Unsatisfied)
    );
}

#[test]
fn complete_classification_is_metered_before_returning_a_decision() {
    for (rule, first) in [
        (ControlRule::OneSuccess, Succeeded),
        (ControlRule::OneFailed, Failed),
        (ControlRule::OneDone, Succeeded),
        (ControlRule::OneDone, Failed),
        (ControlRule::Always, Succeeded),
    ] {
        let parents = [first, Blocked, Uncertain];
        for allowance in [0usize, 1, 2, 3] {
            let mut remaining = allowance;
            let mut visits = 0;
            let mut invocations = 0;
            let result = evaluate_with_meter(rule, &parents, &mut |amount| {
                invocations += 1;
                assert_eq!(amount, 1);
                remaining = remaining
                    .checked_sub(amount)
                    .ok_or(Error("RESOURCE_LIMIT"))?;
                visits += 1;
                Ok(())
            });
            if allowance == parents.len() {
                assert_eq!(result, Ok(UncertaintyBarrier));
                assert_eq!(invocations, parents.len());
            } else {
                assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
                assert_eq!(invocations, allowance + 1);
            }
            assert_eq!(visits, allowance);
        }
        assert_eq!(parents, [first, Blocked, Uncertain]);
    }
    assert_eq!(
        evaluate_with_meter(ControlRule::AllFailed, &[], &mut |_| {
            panic!("invalid root must reject before evaluating parents")
        }),
        Err(Error("INVALID_ROOT_CONTROL_RULE"))
    );
}
