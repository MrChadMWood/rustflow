//! Shared structural validation for atomic local-preview plan submission.

use std::collections::BTreeSet;

use crate::{
    native_task::{Invocation, LossPolicy, Rejection},
    ordinary_retry::RetryPolicy,
};

/// Hard ceiling on the tasks of one ordinary plan. It protects the whole-plan
/// transactions (atomic submission, resume verification, run cancellation and
/// source-free inspection), which read or write every task at once. Readiness
/// and dispatch never depend on it: they page through bounded candidate sets.
pub const MAX_PLAN_TASKS: usize = 100_000;
/// Default configured task limit of one ordinary plan. A deployment may set any
/// limit from 1 to [`MAX_PLAN_TASKS`]; a larger plan is refused at submission.
pub const DEFAULT_PLAN_TASKS: usize = 100_000;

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
    if tasks.len() > MAX_PLAN_TASKS {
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
/// Separately configured execution budgets of one ordinary plan, recorded with
/// the plan so resume, restore and source-free inspection see the same values.
///
/// * `task_ms` bounds waiting for one attempt's task process (import, codec
///   hooks and the body). It is the maximum task duration of an attempt.
/// * `exchange_ms` bounds one control-store exchange (claim, renewal or one
///   completion transaction). The claim lease is derived from it as seven
///   exchanges and renewal is scheduled every two exchanges, so a renewal sent
///   on schedule is answered or abandoned while the lease it extends is live.
/// * `staging_ms` bounds runner-side input staging, output installation and
///   final artifact verification, each separately. Final verification is not
///   renewed concurrently, so it must fit in one fresh lease after reserving
///   one exchange for the completion transaction: at most six exchanges.
///
/// No budget is derived from another one except the lease, and a fixed lease or
/// exchange never limits task duration: renewal keeps the attempt alive.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct PreviewBudgets {
    pub task_ms: u32,
    pub exchange_ms: u32,
    pub staging_ms: u32,
}

impl PreviewBudgets {
    pub const DEFAULT: Self = Self {
        task_ms: 600_000,
        exchange_ms: 5_000,
        staging_ms: 30_000,
    };
    pub const MIN_TASK_MS: u32 = 1_000;
    /// One day; a longer task needs another execution route.
    pub const MAX_TASK_MS: u32 = 86_400_000;
    pub const MIN_EXCHANGE_MS: u32 = 1_000;
    /// One minute, which derives a seven-minute claim lease.
    pub const MAX_EXCHANGE_MS: u32 = 60_000;
    /// Small enough to bound one in-memory object copy; larger payloads
    /// need a larger staging budget.
    pub const MIN_STAGING_MS: u32 = 10;
    /// Leases are this many exchanges.
    pub const LEASE_EXCHANGES: u32 = 7;
    /// Renewal is scheduled this many exchanges after the previous one.
    pub const RENEW_EXCHANGES: u32 = 2;

    pub const fn is_valid(self) -> bool {
        self.task_ms >= Self::MIN_TASK_MS
            && self.task_ms <= Self::MAX_TASK_MS
            && self.exchange_ms >= Self::MIN_EXCHANGE_MS
            && self.exchange_ms <= Self::MAX_EXCHANGE_MS
            && self.staging_ms >= Self::MIN_STAGING_MS
            && self.staging_ms <= (Self::LEASE_EXCHANGES - 1) * self.exchange_ms
    }

    /// The claim lease requested and renewed for every attempt of the plan.
    pub const fn lease_ms(self) -> u32 {
        Self::LEASE_EXCHANGES * self.exchange_ms
    }

    /// Delay between renewal exchanges while an attempt runs.
    pub const fn renew_every_ms(self) -> u32 {
        Self::RENEW_EXCHANGES * self.exchange_ms
    }

    /// Renewal stops this long after claim start even if a staging syscall
    /// is stuck: the task budget plus four staging budgets (input staging,
    /// output installation, final verification and a margin).
    pub const fn supervision_ms(self) -> u64 {
        self.task_ms as u64 + 4 * self.staging_ms as u64
    }
}

impl Default for PreviewBudgets {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// Whether named tasks form a closed acyclic graph: every predecessor names a
/// task in the set and no cycle exists. Linear in tasks plus edges, so the
/// check stays usable at [`MAX_PLAN_TASKS`] regardless of task order or depth.
pub fn closed_acyclic<'a>(tasks: impl IntoIterator<Item = (&'a str, &'a [String])>) -> bool {
    use std::collections::BTreeMap;
    let tasks: Vec<_> = tasks.into_iter().collect();
    let index: BTreeMap<&str, usize> = tasks
        .iter()
        .enumerate()
        .map(|(i, (name, _))| (*name, i))
        .collect();
    if index.len() != tasks.len() {
        return false;
    }
    let mut waiting = vec![0usize; tasks.len()];
    let mut successors = vec![Vec::new(); tasks.len()];
    for (i, (_, predecessors)) in tasks.iter().enumerate() {
        for predecessor in predecessors.iter() {
            let Some(&p) = index.get(predecessor.as_str()) else {
                return false;
            };
            waiting[i] += 1;
            successors[p].push(i);
        }
    }
    let mut ready: Vec<usize> = (0..tasks.len()).filter(|&i| waiting[i] == 0).collect();
    let mut visited = 0;
    while let Some(i) = ready.pop() {
        visited += 1;
        for &s in &successors[i] {
            waiting[s] -= 1;
            if waiting[s] == 0 {
                ready.push(s);
            }
        }
    }
    visited == tasks.len()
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
mod budget_tests {
    use super::PreviewBudgets as B;

    #[test]
    fn default_budgets_keep_the_preview_lease_derivation() {
        let d = B::DEFAULT;
        assert!(d.is_valid());
        assert_eq!((d.lease_ms(), d.renew_every_ms()), (35_000, 10_000));
        assert_eq!(d.supervision_ms(), 12 * 60 * 1000);
        for budgets in [
            B {
                task_ms: 1_000,
                exchange_ms: 1_000,
                staging_ms: 1_000,
            },
            B {
                task_ms: B::MAX_TASK_MS,
                exchange_ms: 60_000,
                staging_ms: 360_000,
            },
            B {
                task_ms: 2_000,
                exchange_ms: 2_000,
                staging_ms: 12_000,
            },
        ] {
            assert!(budgets.is_valid(), "{budgets:?}");
            // Renewal plus its exchange fits in the lease, and a completion
            // renewal, its exchange and the reserved completion exchange fit.
            let (lease, renew, x) = (
                budgets.lease_ms(),
                budgets.renew_every_ms(),
                budgets.exchange_ms,
            );
            assert!(renew + x < lease && x + renew + x <= lease);
            assert!(budgets.staging_ms + x <= lease);
        }
        for budgets in [
            B { task_ms: 999, ..d },
            B {
                task_ms: B::MAX_TASK_MS + 1,
                ..d
            },
            B {
                exchange_ms: 999,
                ..d
            },
            B {
                exchange_ms: 60_001,
                ..d
            },
            B { staging_ms: 9, ..d },
            B {
                staging_ms: 30_001,
                ..d
            },
        ] {
            assert!(!budgets.is_valid(), "{budgets:?}");
        }
    }
}

#[cfg(test)]
mod graph_tests {
    use super::closed_acyclic;

    #[test]
    fn closed_acyclic_is_linear_for_deep_reverse_chains() {
        // Reverse key order makes the naive fixed-point scan quadratic.
        let names: Vec<String> = (0..MAX).map(|i| format!("t{:06}", MAX - i)).collect();
        let preds: Vec<Vec<String>> = (0..MAX)
            .map(|i| {
                if i == 0 {
                    vec![]
                } else {
                    vec![names[i - 1].clone()]
                }
            })
            .collect();
        let started = std::time::Instant::now();
        assert!(closed_acyclic(
            names
                .iter()
                .map(String::as_str)
                .zip(preds.iter().map(Vec::as_slice))
        ));
        assert!(started.elapsed() < std::time::Duration::from_secs(5));
        let mut cyclic = preds.clone();
        cyclic[0] = vec![names[MAX - 1].clone()];
        assert!(!closed_acyclic(
            names
                .iter()
                .map(String::as_str)
                .zip(cyclic.iter().map(Vec::as_slice))
        ));
        let mut open = preds;
        open[3] = vec!["missing".into()];
        assert!(!closed_acyclic(
            names
                .iter()
                .map(String::as_str)
                .zip(open.iter().map(Vec::as_slice))
        ));
        let duplicate = [("a", &[][..]), ("a", &[][..])];
        assert!(!closed_acyclic(duplicate));
    }

    const MAX: usize = super::MAX_PLAN_TASKS;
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
