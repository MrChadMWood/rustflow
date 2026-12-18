//! Shared structural validation for atomic local-preview plan submission.

use std::collections::BTreeSet;

use crate::{
    native_task::{Invocation, LossPolicy, Rejection},
    ordinary_retry::RetryPolicy,
};

const MAX_TASKS: usize = 64;

/// One ordinary invocation and its immutable predecessor and retry declarations.
#[derive(Debug, Clone, Copy)]
pub struct PreviewSubmission<'a> {
    pub invocation: &'a Invocation,
    pub predecessors: &'a [String],
    pub retry: Option<RetryPolicy>,
}

/// Validate one complete plan in topological order. Predecessor lists must
/// already be sorted by task key; task order itself need not be alphabetical.
/// The store must verify its preview authority, reserved run and output
/// contract, and absence of existing invocations in the submission transaction.
pub fn validate_preview_plan(tasks: &[PreviewSubmission<'_>]) -> Result<(), Rejection> {
    validate_plan(tasks, false, None, None)
}

/// A checkpoint root may declare `RetrySafe` without a classified retry: it
/// authorizes only re-entry from its committed checkpoint after a lost
/// continuation. Every other task must keep the default hold.
pub fn validate_checkpoint_preview_plan(
    tasks: &[PreviewSubmission<'_>],
    root: &crate::native_task::InvocationId,
) -> Result<(), Rejection> {
    validate_plan(tasks, false, None, Some(root))
}

/// The named root has a separate output contract. Callers must authenticate the
/// named contract and each scalar consumer's exact slot separately.
pub fn validate_named_preview_plan(
    tasks: &[PreviewSubmission<'_>],
    producer: &Invocation,
) -> Result<(), Rejection> {
    if tasks.len() < 2 || tasks[0].invocation != producer {
        return Err(Rejection::Invalid);
    }
    validate_plan(tasks, false, Some(producer), None)
}

/// Ordinary plan whose asset tasks each pin their own materialization contract.
/// `contracts` maps each asset task to its contract digest; every other task
/// shares one plan-wide contract (scalar, local bytes, or object descriptors).
/// The caller must bind each digest to its retained contract and write set.
pub fn validate_asset_preview_plan(
    tasks: &[PreviewSubmission<'_>],
    contracts: &std::collections::BTreeMap<String, String>,
) -> Result<(), Rejection> {
    if contracts.is_empty()
        || !contracts
            .keys()
            .all(|task| tasks.iter().any(|t| &t.invocation.id.task == task))
        || tasks.iter().any(|task| {
            contracts
                .get(&task.invocation.id.task)
                .is_some_and(|digest| digest != &task.invocation.output_contract)
        })
    {
        return Err(Rejection::Invalid);
    }
    validate_plan_with(tasks, false, None, None, contracts)
}

/// Structural validation for the unconfigured ordinary scalar route.
/// The caller must check the reserved namespace and scalar output contract.
pub fn validate_scalar_preview_plan(tasks: &[PreviewSubmission<'_>]) -> Result<(), Rejection> {
    validate_plan(tasks, true, None, None)
}

fn validate_plan(
    tasks: &[PreviewSubmission<'_>],
    allow_loss_recovery: bool,
    named_root: Option<&Invocation>,
    checkpoint_root: Option<&crate::native_task::InvocationId>,
) -> Result<(), Rejection> {
    validate_plan_with(
        tasks,
        allow_loss_recovery,
        named_root,
        checkpoint_root,
        &std::collections::BTreeMap::new(),
    )
}

fn validate_plan_with(
    tasks: &[PreviewSubmission<'_>],
    allow_loss_recovery: bool,
    named_root: Option<&Invocation>,
    checkpoint_root: Option<&crate::native_task::InvocationId>,
    own_contracts: &std::collections::BTreeMap<String, String>,
) -> Result<(), Rejection> {
    let Some(first) = tasks.first() else {
        return Err(Rejection::Invalid);
    };
    if tasks.len() > MAX_TASKS {
        return Err(Rejection::Invalid);
    }

    let pins = first.invocation;
    let shared = tasks
        .iter()
        .find(|task| !own_contracts.contains_key(&task.invocation.id.task))
        .map(|task| &task.invocation.output_contract);
    let output_contract = if named_root.is_some() {
        &tasks[1].invocation.output_contract
    } else {
        shared.unwrap_or(&pins.output_contract)
    };
    let mut seen = BTreeSet::new();
    for task in tasks {
        let invocation = task.invocation;
        let id = &invocation.id;
        if !invocation.is_valid()
            || (invocation.loss_policy == LossPolicy::RetrySafe
                && ((!allow_loss_recovery && checkpoint_root != Some(id))
                    || task.retry.is_some()))
            || id.run != pins.id.run
            || id.revision != pins.id.revision
            || invocation.definition != id.revision
            || (named_root != Some(invocation)
                && !own_contracts.contains_key(&id.task)
                && &invocation.output_contract != output_contract)
            || task.retry.is_some_and(|retry| !retry.is_valid())
            || task.predecessors.len() > seen.len()
            || !task.predecessors.windows(2).all(|pair| pair[0] < pair[1])
            // Membership proves a valid key for a strictly earlier invocation.
            || !task
                .predecessors
                .iter()
                .all(|predecessor| seen.contains(predecessor.as_str()))
            || !seen.insert(id.task.as_str())
        {
            return Err(Rejection::Invalid);
        }
    }
    Ok(())
}
/// Bounded scalar-preview gate, not a general workflow trigger rule.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TerminalRule {
    AllDone = 0,
    OnSuccess = 1,
    OnFailure = 2,
}

impl TerminalRule {
    pub fn from_code(code: i32) -> Option<Self> {
        match code {
            0 => Some(Self::AllDone),
            1 => Some(Self::OnSuccess),
            2 => Some(Self::OnFailure),
            _ => None,
        }
    }

    /// Evaluate a complete set of definitive parent outcomes.
    pub fn applies(self, succeeded: usize, total: usize) -> bool {
        match self {
            Self::AllDone => true,
            Self::OnSuccess => succeeded == total,
            Self::OnFailure => succeeded < total,
        }
    }

    pub fn accepts_failed_parent(self) -> bool {
        self != Self::OnSuccess
    }

    pub fn is_hook(self) -> bool {
        self != Self::AllDone
    }
}

pub type TerminalRules = std::collections::BTreeMap<String, TerminalRule>;

/// Native run prefix reserved for operator-approved ordinary runs. Other
/// reserved preview, materialization, trigger and stock runs never use it.
pub const APPROVED_RUN_PREFIX: &str = "approved:";

fn approved_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    (1..=63).contains(&bytes.len())
        && (bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit())
        && bytes
            .iter()
            .all(|&b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
}

/// The exact native run ID for an operator-chosen run name.
pub fn approved_run_id(name: &str) -> Option<String> {
    approved_name(name).then(|| format!("{APPROVED_RUN_PREFIX}{name}"))
}

/// Whether a native run belongs to the operator-approved multi-run route.
/// Admission of such a run always requires a current plan approval.
pub fn is_approved_run(run: &str) -> bool {
    run.starts_with(APPROVED_RUN_PREFIX)
        && run
            .strip_prefix(APPROVED_RUN_PREFIX)
            .is_some_and(approved_name)
}

/// Structural validation for one approved ordinary scalar plan: the shared
/// plan rules, an approved run, no classified retry, Hold or retry-safe loss.
/// The caller checks the scalar output contract and the stored invocations.
pub fn validate_approved_plan(tasks: &[PreviewSubmission<'_>]) -> Result<(), Rejection> {
    validate_plan(tasks, true, None, None)?;
    if !is_approved_run(&tasks[0].invocation.id.run)
        || tasks.iter().any(|task| task.retry.is_some())
    {
        return Err(Rejection::Invalid);
    }
    Ok(())
}

/// Digest of the exact invocation pins one approval authorizes, independent
/// of task order. It covers the run, revision, definition, input and output
/// pins, loss policy, and the sorted predecessor list of every task.
pub fn approved_plan_pins(tasks: &[PreviewSubmission<'_>]) -> Result<String, Rejection> {
    #[derive(serde::Serialize)]
    struct Pin<'a> {
        task: &'a str,
        definition: &'a str,
        inputs: &'a str,
        output_contract: &'a str,
        retry_safe: bool,
        predecessors: &'a [String],
    }
    #[derive(serde::Serialize)]
    struct Pins<'a> {
        run: &'a str,
        revision: &'a str,
        tasks: Vec<Pin<'a>>,
    }
    let first = tasks.first().ok_or(Rejection::Invalid)?.invocation;
    let mut pins: Vec<_> = tasks
        .iter()
        .map(|task| Pin {
            task: &task.invocation.id.task,
            definition: &task.invocation.definition,
            inputs: &task.invocation.inputs,
            output_contract: &task.invocation.output_contract,
            retry_safe: task.invocation.loss_policy == LossPolicy::RetrySafe,
            predecessors: task.predecessors,
        })
        .collect();
    pins.sort_by(|a, b| a.task.cmp(b.task));
    if pins.windows(2).any(|pair| pair[0].task == pair[1].task)
        || tasks.iter().any(|task| {
            task.invocation.id.run != first.id.run
                || task.invocation.id.revision != first.id.revision
        })
    {
        return Err(Rejection::Invalid);
    }
    let mut bytes = b"rustflow/approved-plan-pins/v1\0".to_vec();
    serde_json::to_writer(
        &mut bytes,
        &Pins {
            run: &first.id.run,
            revision: &first.id.revision,
            tasks: pins,
        },
    )
    .map_err(|_| Rejection::Invalid)?;
    Ok(crate::identity::blob_digest(&bytes))
}

#[cfg(test)]
mod approved_tests {
    use super::*;
    use crate::native_task::InvocationId;

    fn invocation(run: &str, task: &str) -> Invocation {
        Invocation {
            id: InvocationId {
                run: run.into(),
                revision: "rev".into(),
                task: task.into(),
            },
            definition: "rev".into(),
            inputs: "in".into(),
            output_contract: "out".into(),
            loss_policy: LossPolicy::Hold,
        }
    }

    #[test]
    fn approved_runs_are_disjoint_from_reserved_runs() {
        assert_eq!(
            approved_run_id("nightly-a").as_deref(),
            Some("approved:nightly-a")
        );
        assert!(is_approved_run("approved:nightly-a"));
        for bad in ["", "Nightly", "-a", "a.b", "a:b", &"a".repeat(64)] {
            assert!(approved_run_id(bad).is_none(), "{bad}");
        }
        for reserved in [
            "local-preview-v1",
            "local-materialization-v1",
            "approved:",
            "approved:A",
        ] {
            assert!(!is_approved_run(reserved), "{reserved}");
        }
    }

    #[test]
    fn plan_pins_bind_run_policy_and_edges_not_order() {
        let a = invocation("approved:x", "a");
        let b = invocation("approved:x", "b");
        let edge = vec!["a".to_string()];
        let none: Vec<String> = vec![];
        let plan = |a: &Invocation, b: &Invocation, edges: &[String]| {
            approved_plan_pins(&[
                PreviewSubmission {
                    invocation: a,
                    predecessors: &none,
                    retry: None,
                },
                PreviewSubmission {
                    invocation: b,
                    predecessors: edges,
                    retry: None,
                },
            ])
            .unwrap()
        };
        let base = plan(&a, &b, &edge);
        assert_eq!(
            base,
            approved_plan_pins(&[
                PreviewSubmission {
                    invocation: &b,
                    predecessors: &edge,
                    retry: None
                },
                PreviewSubmission {
                    invocation: &a,
                    predecessors: &none,
                    retry: None
                },
            ])
            .unwrap()
        );
        assert_ne!(base, plan(&a, &b, &none));
        let safe = Invocation {
            loss_policy: LossPolicy::RetrySafe,
            ..b.clone()
        };
        assert_ne!(base, plan(&a, &safe, &edge));
        let other = (invocation("approved:y", "a"), invocation("approved:y", "b"));
        assert_ne!(base, plan(&other.0, &other.1, &edge));
        assert!(
            validate_approved_plan(&[PreviewSubmission {
                invocation: &invocation("local-preview-v1", "a"),
                predecessors: &none,
                retry: None,
            }])
            .is_err()
        );
    }
}
