//! Restore: validate an inactive copy and activate it under a new
//! incarnation.
//!
//! A restored deployment (a copy of an inactive one, or any deployment that
//! was deactivated) stays inactive and writes nothing until it is activated.
//! Validation reads every run and checks its references: each succeeded
//! invocation has an accepted success, its own or the bound one of a linked
//! run, whose outputs are intact (an external value is verified in its
//! artifact store through the engine's `ArtifactCheck`); each running invocation has its running
//! attempt; each linked run's parent exists; each dispatched automation
//! request names a run that exists or its tombstone, and each sensor's
//! latest evaluator run exists. Activation revalidates in its
//! own write transaction, refuses while an unsettled invocation carries an
//! absolute deadline (a restore never renews a cutoff on another clock), then
//! records a fresh incarnation that was never recorded before and settles
//! every attempt that was running in the copy through the ordinary recovery
//! rule: its fence belongs to an earlier incarnation and can never be
//! presented again, so `RetrySafe` work returns to `ready` and everything
//! else is `held` with its admission. Open holds, once admissions,
//! reservations, retry budgets and deadlines carry over unchanged.
//!
//! Ports the meaning of the route-based `validate_local_preview_restore`,
//! `activate_local_preview_restore` and `restore::activate`.

use crate::link::{Action, RerunDecision};
use crate::*;
use flow_model::native_task::OutcomeStatus;

/// What validation found, and for an activation what it did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RestoreReport {
    /// The current incarnation: the inactive one validated, or the new one.
    pub incarnation: String,
    pub active: bool,
    pub runs: u64,
    pub invocations: u64,
    /// Invocations of linked runs bound to an earlier acceptance.
    pub bindings: u64,
    pub open_holds: u64,
    /// Invocations waiting in `deferred` with their committed checkpoint.
    pub checkpoints: u64,
    /// Unsettled invocations with an absolute deadline. Activation refuses
    /// while there is one.
    pub cutoffs: Vec<InvocationId>,
    /// Dangling or damaged references. Activation refuses while there is one.
    pub problems: Vec<String>,
    /// Running attempts settled by the activation, with the outcome.
    pub recovered: Vec<(InvocationId, Recovery)>,
}

const PAGE: u32 = 256;

fn slots(row: &InvocationRow) -> Vec<plan::SlotContract> {
    serde_json::from_str(&row.output_slots).unwrap_or_default()
}

/// Check every reference of the deployment in `tx`.
fn scan<T: Tx + ?Sized>(
    tx: &mut T,
    report: &mut RestoreReport,
    artifacts: Option<&ArtifactCheck>,
) -> StoreResult<()> {
    let mut after_run: Option<String> = None;
    loop {
        let runs = tx.load_runs(after_run.as_deref(), PAGE)?;
        let Some(last) = runs.last() else { break };
        after_run = Some(last.run.clone());
        for run in runs {
            report.runs += 1;
            let link = match tx.load_run_link(&run.run)? {
                Some(row) => {
                    if tx.load_run_summary(&row.parent)?.is_none() {
                        report.problems.push(format!(
                            "run {}: linked parent {} missing",
                            run.run, row.parent
                        ));
                    }
                    match RerunDecision::parse(&row.decision) {
                        Some(decision) => Some(decision),
                        None => {
                            report
                                .problems
                                .push(format!("run {}: link decision unreadable", run.run));
                            None
                        }
                    }
                }
                None => None,
            };
            let mut after: Option<String> = None;
            loop {
                let page = tx.load_run_page(&run.run, after.as_deref(), PAGE)?;
                let Some(last) = page.tasks.last() else { break };
                after = Some(last.0.id.task.clone());
                for (row, attempt) in page.tasks {
                    report.invocations += 1;
                    check(tx, report, link.as_ref(), &row, attempt.as_ref(), artifacts)?;
                }
            }
        }
    }
    let mut after_hold: Option<(String, String, i64)> = None;
    loop {
        let holds = tx.load_holds(after_hold.as_ref(), PAGE)?;
        let Some(last) = holds.last() else { break };
        after_hold = Some((last.run.clone(), last.task.clone(), last.epoch));
        report.open_holds += holds.len() as u64;
    }
    scan_automation(tx, report)
}

/// Automation's references (format 216): a `dispatched` request names a
/// run that exists or its tombstone; a sensor's latest evaluator run exists.
fn scan_automation<T: Tx + ?Sized>(tx: &mut T, report: &mut RestoreReport) -> StoreResult<()> {
    let mut after: Option<String> = None;
    loop {
        let automations = tx.load_automations(after.as_deref(), PAGE)?;
        let Some(last) = automations.last() else {
            break;
        };
        after = Some(last.name.clone());
        for automation in automations {
            if let Some(run) = &automation.evaluation_run
                && tx.load_run_summary(run)?.is_none()
            {
                report.problems.push(format!(
                    "automation {}: evaluator run {run} missing",
                    automation.name
                ));
            }
            let mut after_key: Option<String> = None;
            loop {
                let requests = tx.load_requests(&automation.name, after_key.as_deref(), PAGE)?;
                let Some(last) = requests.last() else { break };
                after_key = Some(last.key.clone());
                for request in requests {
                    let Some(run) = request.run.as_ref() else {
                        continue;
                    };
                    if tx.load_run_summary(run)?.is_none() && tx.load_tombstone(run)?.is_none() {
                        report.problems.push(format!(
                            "automation {} request {}: run {run} missing",
                            automation.name, request.key
                        ));
                    }
                }
            }
        }
    }
    Ok(())
}

fn check<T: Tx + ?Sized>(
    tx: &mut T,
    report: &mut RestoreReport,
    link: Option<&RerunDecision>,
    row: &InvocationRow,
    attempt: Option<&AttemptRow>,
    artifacts: Option<&ArtifactCheck>,
) -> StoreResult<()> {
    let at = format!("{}/{}", row.id.run, row.id.task);
    if row.state == InvocationState::Running
        && attempt.is_none_or(|attempt| attempt.state != AttemptState::Running)
    {
        report
            .problems
            .push(format!("{at}: running without its running attempt"));
    }
    if !row.state.is_terminal() && row.deadline_at_ms.is_some() {
        report.cutoffs.push(row.id.clone());
    }
    // A waiting or re-entered checkpoint cut: the work still to run needs
    // the committed checkpoint, so it is checked like an input.
    if !row.state.is_terminal() && row.checkpoint.is_some() && row.epoch > 0 {
        let checkpoint = tx.load_checkpoint(&row.id.run, &row.id.task, None)?;
        if row.state == InvocationState::Deferred {
            report.checkpoints += 1;
            let witnessed = attempt.is_some_and(|attempt| {
                attempt.state == AttemptState::Deferred
                    && checkpoint.as_ref().is_some_and(|checkpoint| {
                        checkpoint.epoch == row.epoch
                            && attempt.commit.as_ref() == Some(&checkpoint.commit)
                            && checkpoint.wake_at_ms == row.not_before_ms
                    })
            });
            if !witnessed {
                report.problems.push(format!(
                    "{at}: deferred without its deferred attempt and checkpoint"
                ));
            }
        }
        if checkpoint
            .as_ref()
            .is_some_and(|checkpoint| !checkpoint_intact(checkpoint, artifacts))
        {
            report
                .problems
                .push(format!("{at}: committed checkpoint missing or damaged"));
        }
    }
    if row.state != InvocationState::Succeeded {
        return Ok(());
    }
    let bound = link
        .and_then(|decision| decision.task(&row.id.task))
        .filter(|decision| decision.action == Action::Bind);
    let commit = match bound {
        Some(bound) => {
            report.bindings += 1;
            let commit = bound.commit.clone().unwrap_or_default();
            let row_commit = tx
                .load_binding(&row.id.run, &row.id.task)?
                .map(|binding| binding.commit);
            if row_commit.as_ref() != Some(&commit) {
                report.problems.push(format!(
                    "{at}: binding row disagrees with the link decision"
                ));
                return Ok(());
            }
            let accepted = tx
                .load_attempt_by_commit(&commit)?
                .is_some_and(|attempt| attempt.status == Some(OutcomeStatus::Succeeded));
            if !accepted {
                report
                    .problems
                    .push(format!("{at}: bound acceptance {commit} missing"));
                return Ok(());
            }
            commit
        }
        None => match attempt
            .filter(|attempt| attempt.status == Some(OutcomeStatus::Succeeded))
            .and_then(|attempt| attempt.commit.clone())
        {
            Some(commit) => commit,
            None => {
                report
                    .problems
                    .push(format!("{at}: succeeded without an accepted success"));
                return Ok(());
            }
        },
    };
    let outputs = tx.load_outputs(&commit)?;
    let complete = slots(row)
        .iter()
        .filter(|slot| slot.required)
        .all(|slot| outputs.iter().any(|output| output.slot == slot.slot));
    let intact = outputs
        .iter()
        .all(|output| output_intact(output, artifacts));
    if !intact || !complete {
        report
            .problems
            .push(format!("{at}: outputs of {commit} missing or damaged"));
    }
    Ok(())
}

fn refused(report: &RestoreReport) -> Option<Error> {
    let mut found: Vec<Diagnostic> = report
        .problems
        .iter()
        .map(|problem| Diagnostic {
            code: "RESTORE_REFERENCE",
            task: None,
            message: problem.clone(),
        })
        .collect();
    found.extend(report.cutoffs.iter().map(|id| Diagnostic {
        code: "RESTORE_ABSOLUTE_CUTOFF",
        task: Some(id.task.clone()),
        message: format!(
            "run {}: an absolute deadline is never renewed by restore",
            id.run
        ),
    }));
    (!found.is_empty()).then_some(Error::Invalid(found))
}

fn inactive_pinned(pinned: &Deployment, row: &DeploymentRow) -> Result<()> {
    if row.namespace != pinned.namespace || row.incarnation != pinned.incarnation {
        return Err(Rejection::Stale.into());
    }
    if row.active {
        return Err(Error::Invalid(vec![Diagnostic {
            code: "RESTORE_ACTIVE",
            task: None,
            message: "the deployment is active; restore validates an inactive copy".into(),
        }]));
    }
    Ok(())
}

impl<S: Store> Engine<S> {
    /// Whether the deployment is active under the incarnation this handle
    /// pinned. A read; it decides nothing.
    pub fn deployment_active(&mut self) -> Result<bool> {
        let (row, _) = self.store.begin(Intent::Read)?.load_deployment()?;
        Ok(Self::active(&self.deployment, &row).is_ok())
    }

    /// Validate this inactive deployment as a restore. Read-only: it grants
    /// nothing. Refused when the deployment is active or its incarnation is
    /// not the one this handle pinned.
    pub fn validate_restore(&mut self) -> Result<RestoreReport> {
        let mut tx = self.store.begin(Intent::Read)?;
        let (row, _) = tx.load_deployment()?;
        inactive_pinned(&self.deployment, &row)?;
        let mut report = RestoreReport {
            incarnation: row.incarnation,
            ..RestoreReport::default()
        };
        scan(&mut tx, &mut report, self.artifacts.as_ref())?;
        Ok(report)
    }

    /// Validate and activate this inactive deployment under a new
    /// incarnation in one transaction, settling every attempt that was
    /// running in the copy. Refused, writing nothing, on any problem or
    /// absolute cutoff. On `CommitUnknown`, reopen and read the deployment:
    /// an active, different incarnation means it committed.
    pub fn activate_restored(&mut self) -> Result<RestoreReport> {
        let mut tx = self.store.begin(Intent::Write)?;
        let (row, now_ms) = tx.lock_deployment()?;
        inactive_pinned(&self.deployment, &row)?;
        let mut report = RestoreReport::default();
        scan(&mut tx, &mut report, self.artifacts.as_ref())?;
        if let Some(error) = refused(&report) {
            return Err(error);
        }
        let incarnation = tx.fresh_id()?;
        tx.apply(vec![
            Mutation::SetDeployment {
                expect_incarnation: row.incarnation,
                incarnation: incarnation.clone(),
                active: true,
            },
            Mutation::InsertIncarnation {
                incarnation: incarnation.clone(),
                at_ms: now_ms,
            },
        ])?;
        loop {
            let running = tx.load_expiring(PAGE)?;
            if running.is_empty() {
                break;
            }
            for (id, _) in running {
                let ctx = tx.load_settle_context(&id)?;
                let checkpointed = Self::checkpointed(&mut tx, &ctx)?;
                let (recovery, mutations) = decide::decide_restore_recover(&ctx, checkpointed)?;
                if mutations.is_empty() {
                    return Err(StoreError::Corrupt(format!(
                        "running attempt of {}/{} not settled by restore",
                        id.run, id.task
                    ))
                    .into());
                }
                tx.apply(mutations)?;
                report.recovered.push((id, recovery));
            }
        }
        committed(tx)?;
        self.deployment.incarnation = incarnation.clone();
        report.incarnation = incarnation;
        report.active = true;
        Ok(report)
    }
}
