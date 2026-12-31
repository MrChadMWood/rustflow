//! Trigger rules over durable predecessor outcomes.
//!
//! The one evaluation function behind the ready projection, the claim guard,
//! propagation and reconcile. It reads only how many predecessors are in
//! each [`PredecessorOutcome`], so it is idempotent and its answer can be
//! rebuilt at any time: a dependant's stored [`PredecessorCounts`] are moved
//! one edge at a time as predecessors settle, and reconcile recounts them
//! from the states. Only terminal states decide; `held` and every other
//! non-terminal state keep a dependant waiting. A cancelled predecessor
//! counts with the failed ones: its dependants did not get what they asked
//! for, and nothing was skipped by design.

use flow_store_api::{
    EdgeKind, InvocationState, PredecessorCounts, PredecessorOutcome, TriggerRule,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Readiness {
    /// Not decidable yet.
    Pending,
    Ready,
    /// Becomes `skipped`: user code does not run and nothing failed.
    Skip,
    /// Becomes `upstream_failed`: user code does not run.
    UpstreamFailed,
}

/// The rule over the counted predecessors' states.
pub fn evaluate(rule: TriggerRule, states: impl IntoIterator<Item = InvocationState>) -> Readiness {
    let counts = PredecessorCounts::of(
        states
            .into_iter()
            .map(|state| (EdgeKind::Control, PredecessorOutcome::of(state))),
    );
    decide(rule, &counts)
}

/// The rule over stored counts; `ordering` is not read here.
pub fn decide(rule: TriggerRule, counts: &PredecessorCounts) -> Readiness {
    let (succeeded, failed, skipped) = (counts.succeeded, counts.failed, counts.skipped);
    let total = counts.total();
    let pending = counts.open > 0;
    let pending_or = |decided| if pending { Readiness::Pending } else { decided };
    if total == 0 {
        return Readiness::Ready;
    }
    match rule {
        TriggerRule::AllSuccess if failed > 0 => Readiness::UpstreamFailed,
        TriggerRule::AllSuccess if skipped > 0 => Readiness::Skip,
        TriggerRule::AllSuccess => pending_or(Readiness::Ready),
        TriggerRule::AllDone => pending_or(Readiness::Ready),
        TriggerRule::OneSuccess if succeeded > 0 => Readiness::Ready,
        TriggerRule::OneSuccess if failed > 0 => pending_or(Readiness::UpstreamFailed),
        TriggerRule::OneSuccess => pending_or(Readiness::Skip),
        TriggerRule::NoneFailed if failed > 0 => Readiness::UpstreamFailed,
        TriggerRule::NoneFailed => pending_or(Readiness::Ready),
        TriggerRule::NoneFailedMinOneSuccess if failed > 0 => Readiness::UpstreamFailed,
        TriggerRule::NoneFailedMinOneSuccess if succeeded > 0 => pending_or(Readiness::Ready),
        TriggerRule::NoneFailedMinOneSuccess => pending_or(Readiness::Skip),
        // Hooks decide only once every predecessor settled; the hook that
        // does not apply is skipped, never upstream-failed.
        TriggerRule::OnSuccess if succeeded == total => Readiness::Ready,
        TriggerRule::OnSuccess => pending_or(Readiness::Skip),
        TriggerRule::OnFailure if failed > 0 => pending_or(Readiness::Ready),
        TriggerRule::OnFailure => pending_or(Readiness::Skip),
    }
}

#[cfg(test)]
mod tests {
    use super::Readiness::{Pending, Ready, Skip, UpstreamFailed};
    use super::*;
    use InvocationState::{Cancelled, Failed, Held, Running, Skipped, Succeeded};
    use TriggerRule::*;

    #[test]
    fn every_rule_over_decided_and_undecided_predecessors() {
        // (states, [all_success, all_done, one_success, none_failed, none_failed_min_one_success])
        let table: &[(&[InvocationState], [Readiness; 5])] = &[
            (&[], [Ready; 5]),
            (&[Succeeded, Succeeded], [Ready; 5]),
            (
                &[Succeeded, Running],
                [Pending, Pending, Ready, Pending, Pending],
            ),
            (
                &[Succeeded, Held],
                [Pending, Pending, Ready, Pending, Pending],
            ),
            (
                &[Succeeded, Failed],
                [UpstreamFailed, Ready, Ready, UpstreamFailed, UpstreamFailed],
            ),
            (
                &[Running, Failed],
                [
                    UpstreamFailed,
                    Pending,
                    Pending,
                    UpstreamFailed,
                    UpstreamFailed,
                ],
            ),
            (&[Succeeded, Skipped], [Skip, Ready, Ready, Ready, Ready]),
            (&[Skipped, Skipped], [Skip, Ready, Skip, Ready, Skip]),
            (
                &[Skipped, Running],
                [Skip, Pending, Pending, Pending, Pending],
            ),
            (
                &[Failed, Skipped],
                [
                    UpstreamFailed,
                    Ready,
                    UpstreamFailed,
                    UpstreamFailed,
                    UpstreamFailed,
                ],
            ),
            (
                &[Cancelled, Succeeded],
                [UpstreamFailed, Ready, Ready, UpstreamFailed, UpstreamFailed],
            ),
            (
                &[InvocationState::UpstreamFailed],
                [
                    UpstreamFailed,
                    Ready,
                    UpstreamFailed,
                    UpstreamFailed,
                    UpstreamFailed,
                ],
            ),
        ];
        let rules = [
            AllSuccess,
            AllDone,
            OneSuccess,
            NoneFailed,
            NoneFailedMinOneSuccess,
        ];
        for (states, expected) in table {
            for (rule, expected) in rules.iter().zip(expected) {
                assert_eq!(
                    evaluate(*rule, states.iter().copied()),
                    *expected,
                    "{rule:?} over {states:?}"
                );
            }
        }
    }

    #[test]
    fn hooks_wait_for_every_predecessor_and_skip_when_they_do_not_apply() {
        // (states, [on_success, on_failure])
        let table: &[(&[InvocationState], [Readiness; 2])] = &[
            (&[Succeeded, Succeeded], [Ready, Skip]),
            (&[Succeeded, Running], [Pending, Pending]),
            (&[Failed, Running], [Pending, Pending]),
            (&[Succeeded, Held], [Pending, Pending]),
            (&[Succeeded, Failed], [Skip, Ready]),
            (&[Cancelled], [Skip, Ready]),
            (&[InvocationState::UpstreamFailed], [Skip, Ready]),
            (&[Succeeded, Skipped], [Skip, Skip]),
        ];
        for (states, [success, failure]) in table {
            assert_eq!(
                evaluate(OnSuccess, states.iter().copied()),
                *success,
                "{states:?}"
            );
            assert_eq!(
                evaluate(OnFailure, states.iter().copied()),
                *failure,
                "{states:?}"
            );
        }
        assert!(OnSuccess.is_hook() && OnFailure.is_hook() && !AllDone.is_hook());
    }
}
