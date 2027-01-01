//! Restore: validate an inactive copy and activate it under a new
//! incarnation.
//!
//! A restored deployment (a copy of an inactive one, or any deployment that
//! was deactivated) stays inactive and writes nothing until it is activated.
//! Validation reads every run and checks its references: each succeeded
//! invocation has an accepted success, its own or the bound one of a linked
//! run, whose outputs are intact (an external value is verified in its
//! artifact store through the engine's `ArtifactCheck`, and a value that
//! value retention expired stays expired, with its record; an empty poll
//! and a consumer's `UNCHANGED` acceptance keep no output); each running invocation has its running
//! attempt; each linked run's parent exists; each dispatched automation
//! request names a run that exists or its tombstone, and each sensor's
//! latest evaluator run exists; each source's polls and each consumer's
//! applications name what they were given (a stored materialization, or
//! one retention removed with its run); each waiting invocation's
//! predecessor counts agree with its edges. Activation revalidates in its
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
use std::collections::{BTreeMap, BTreeSet};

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
    /// Outputs of accepted successes whose value retention let go: kept
    /// expired, with their records, not counted as damaged.
    pub expired: u64,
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
    let confirming = confirming_commits(tx)?;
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
            let mut gates = BTreeMap::new();
            loop {
                let page = tx.load_run_page(&run.run, after.as_deref(), PAGE)?;
                let Some(last) = page.tasks.last() else { break };
                after = Some(last.0.id.task.clone());
                for (row, attempt) in page.tasks {
                    report.invocations += 1;
                    check(
                        tx,
                        report,
                        link.as_ref(),
                        &row,
                        attempt.as_ref(),
                        artifacts,
                        &confirming,
                    )?;
                    gates.insert(row.id.task.clone(), row.gate.clone());
                }
            }
            scan_run_217(tx, report, &run.run, &gates)?;
        }
    }
    let mut after_hold: Option<(String, String, i64)> = None;
    loop {
        let holds = tx.load_holds(after_hold.as_ref(), PAGE)?;
        let Some(last) = holds.last() else { break };
        after_hold = Some((last.run.clone(), last.task.clone(), last.epoch));
        report.open_holds += holds.len() as u64;
    }
    scan_readiness(tx, report)?;
    scan_automation(tx, report)?;
    scan_partitions(tx, report)?;
    scan_orders(tx, report)?;
    scan_capture(tx, report)
}

/// Each waiting invocation's predecessor counts are the sum of what its
/// first edges' `seen` outcomes count. An edge whose predecessor has since
/// settled is no problem: the next propagation or reconcile moves it.
fn scan_readiness<T: Tx + ?Sized>(tx: &mut T, report: &mut RestoreReport) -> StoreResult<()> {
    let mut after: Option<InvocationId> = None;
    loop {
        let page = tx.load_waiting(after.as_ref(), PAGE)?;
        for dependent in &page.dependents {
            let counted =
                PredecessorCounts::of(dependent.edges.iter().map(|edge| (edge.kind, edge.seen)));
            if counted != dependent.counts {
                let id = &dependent.invocation.id;
                report.problems.push(format!(
                    "invocation {}/{}: predecessor counts {:?} disagree with its edges {:?}",
                    id.run, id.task, dependent.counts, counted
                ));
            }
        }
        match page.next {
            Some(next) => after = Some(next),
            None => return Ok(()),
        }
    }
}

/// The streams a stored gate names: every string under a `stream` key.
fn gate_streams(gate: &str) -> BTreeSet<String> {
    fn walk(value: &serde_json::Value, out: &mut BTreeSet<String>) {
        match value {
            serde_json::Value::Object(map) => {
                for (key, value) in map {
                    match (key.as_str(), value) {
                        ("stream", serde_json::Value::String(stream)) => {
                            out.insert(stream.clone());
                        }
                        _ => walk(value, out),
                    }
                }
            }
            serde_json::Value::Array(items) => items.iter().for_each(|item| walk(item, out)),
            _ => {}
        }
    }
    let mut out = BTreeSet::new();
    if let Ok(value) = serde_json::from_str::<serde_json::Value>(gate) {
        walk(&value, &mut out);
    }
    out
}

/// A run's partition and ordering rows: each selection's
/// revision exists in its domain; each pinned input, order member and
/// decision names an invocation of the run; a bound input's commit exists
/// or its run has a tombstone; a gate naming a stream has its member row.
fn scan_run_217<T: Tx + ?Sized>(
    tx: &mut T,
    report: &mut RestoreReport,
    run: &str,
    gates: &BTreeMap<String, String>,
) -> StoreResult<()> {
    for selection in tx.load_run_partitions(run)? {
        let revision_known = tx
            .load_partition_domain(&selection.domain)?
            .is_some_and(|domain| selection.revision <= domain.revision)
            && tx
                .load_partition_domain_revision(&selection.domain, selection.revision)?
                .is_some();
        if !revision_known {
            report.problems.push(format!(
                "run {run}: partition domain {} has no revision {}",
                selection.domain, selection.revision
            ));
        }
    }
    for input in tx.load_asset_inputs(run, None)? {
        if !gates.contains_key(&input.task) {
            report.problems.push(format!(
                "{run}/{}: asset input without its invocation",
                input.task
            ));
        }
        if input.state == flow_store_api::partitions::AssetInputState::Bound
            && let (Some(commit), Some(source)) = (&input.commit, &input.source_run)
            && tx.load_attempt_by_commit(commit)?.is_none()
            && tx.load_tombstone(source)?.is_none()
        {
            report.problems.push(format!(
                "{run}/{}: asset input {} bound to missing commit {commit}",
                input.task, input.parameter
            ));
        }
    }
    let members = tx.load_order_members(run, None)?;
    for member in &members {
        if !gates.contains_key(&member.task) {
            report.problems.push(format!(
                "{run}/{}: order member without its invocation",
                member.task
            ));
        }
    }
    for decision in tx.load_order_decisions(run, None)? {
        if !gates.contains_key(&decision.task) {
            report.problems.push(format!(
                "{run}/{}: order decision without its invocation",
                decision.task
            ));
        }
    }
    for (task, gate) in gates {
        for stream in gate_streams(gate) {
            if !members
                .iter()
                .any(|m| &m.task == task && m.stream == stream)
            {
                report.problems.push(format!(
                    "{run}/{task}: gate names stream {stream} without an order member"
                ));
            }
        }
    }
    Ok(())
}

/// Partitions' references: members within their domain's
/// revision, bindings to existing domains (and a multi domain's
/// dimensions), records that agree with their asset's binding, and export
/// watermarks within their automation's evaluations.
fn scan_partitions<T: Tx + ?Sized>(tx: &mut T, report: &mut RestoreReport) -> StoreResult<()> {
    let mut after: Option<String> = None;
    loop {
        let domains = tx.load_partition_domains(after.as_deref(), PAGE)?;
        let Some(last) = domains.last() else { break };
        after = Some(last.name.clone());
        for domain in domains {
            if tx
                .load_partition_member_revision(&domain.name)?
                .is_some_and(|revision| revision > domain.revision)
            {
                report.problems.push(format!(
                    "partition domain {}: a member names a revision above {}",
                    domain.name, domain.revision
                ));
            }
            if domain.kind == flow_store_api::partitions::DomainKind::Multi {
                match crate::partition_domains::parse_definition(&domain.document) {
                    Ok(flow_core::slices::Domain::Multi(multi)) => {
                        for (_, dimension) in &multi.dimensions {
                            if tx.load_partition_domain(dimension)?.is_none() {
                                report.problems.push(format!(
                                    "partition domain {}: dimension {dimension} missing",
                                    domain.name
                                ));
                            }
                        }
                    }
                    _ => report.problems.push(format!(
                        "partition domain {}: its multi definition does not parse",
                        domain.name
                    )),
                }
            }
        }
    }
    let mut after: Option<String> = None;
    loop {
        let bindings = tx.load_asset_partitions(after.as_deref(), PAGE)?;
        let Some(last) = bindings.last() else { break };
        after = Some(last.asset.clone());
        for binding in bindings {
            if tx.load_partition_domain(&binding.domain)?.is_none() {
                report.problems.push(format!(
                    "asset {}: partition domain {} missing",
                    binding.asset, binding.domain
                ));
            }
        }
    }
    for asset in tx.load_slice_mismatches(PAGE)? {
        report.problems.push(format!(
            "asset {asset}: records disagree with its partition binding"
        ));
    }
    let mut after: Option<String> = None;
    loop {
        let automations = tx.load_automations(after.as_deref(), PAGE)?;
        let Some(last) = automations.last() else {
            break;
        };
        after = Some(last.name.clone());
        for automation in automations {
            if tx
                .load_evaluation_export(&automation.name)?
                .is_some_and(|export| export.exported_evaluation > export.evaluation)
            {
                report.problems.push(format!(
                    "automation {}: exported evaluation above its evaluation",
                    automation.name
                ));
            }
        }
    }
    Ok(())
}

/// Ordering's references: every unit and mark names an
/// existing stream; a unit with facts names a commit that exists or whose
/// run has a tombstone.
fn scan_orders<T: Tx + ?Sized>(tx: &mut T, report: &mut RestoreReport) -> StoreResult<()> {
    let mut after: Option<String> = None;
    loop {
        let names = tx.load_order_stream_names(after.as_deref(), PAGE)?;
        let Some(last) = names.last() else { break };
        after = Some(last.clone());
        for stream in names {
            if tx.load_order_stream(&stream)?.is_none() {
                report.problems.push(format!(
                    "order stream {stream}: missing for its units or marks"
                ));
            }
            let mut after_position: Option<String> = None;
            loop {
                let units = tx.load_order_units(&stream, after_position.as_deref(), PAGE)?;
                let Some(last) = units.last() else { break };
                after_position = Some(last.position.clone());
                for unit in units {
                    let (Some(commit), Some(run)) = (&unit.commit, &unit.run) else {
                        continue;
                    };
                    if unit.facts.is_empty() {
                        continue;
                    }
                    if tx.load_attempt_by_commit(commit)?.is_none()
                        && tx.load_tombstone(run)?.is_none()
                    {
                        report.problems.push(format!(
                            "order unit {stream}/{}: commit {commit} missing",
                            unit.position
                        ));
                    }
                }
            }
        }
    }
    Ok(())
}

/// Whether a record `commit` wrote is gone with its run's retention: its
/// attempt is gone and the store has removed runs. A present attempt
/// whose record is missing is damage, not retention.
fn retained_away<T: Tx + ?Sized>(tx: &mut T, commit: &str) -> StoreResult<bool> {
    Ok(tx.load_attempt_by_commit(commit)?.is_none()
        && !tx.load_tombstones(None, None, 1)?.is_empty())
}

/// Capture's references (CAP-06): every source's newest poll is its
/// revision, and each poll's commit names an attempt or its run's
/// tombstone; every application names a stored materialization (or one
/// retention removed with its run), a generation its consumer reached, and
/// an `admitted` one a run that exists.
fn scan_capture<T: Tx + ?Sized>(tx: &mut T, report: &mut RestoreReport) -> StoreResult<()> {
    let mut after: Option<String> = None;
    loop {
        let sources = tx.load_sources(after.as_deref(), PAGE)?;
        let Some(last) = sources.last() else { break };
        after = Some(last.name.clone());
        for source in sources {
            let newest = tx.load_source_polls(&source.name, None, 1)?;
            if newest.first().map(|p| p.revision) != Some(source.revision) {
                report.problems.push(format!(
                    "source {}: revision {} is not its newest poll",
                    source.name, source.revision
                ));
            }
            let mut before: Option<i64> = None;
            loop {
                let polls = tx.load_source_polls(&source.name, before, PAGE)?;
                let Some(last) = polls.last() else { break };
                before = Some(last.revision);
                for poll in polls {
                    let (Some(commit), Some(run)) = (&poll.commit, &poll.run) else {
                        continue;
                    };
                    if tx.load_attempt_by_commit(commit)?.is_none()
                        && tx.load_tombstone(run)?.is_none()
                    {
                        report.problems.push(format!(
                            "source {} poll {}: commit {commit} missing",
                            source.name, poll.revision
                        ));
                    }
                }
            }
        }
    }
    let mut after: Option<String> = None;
    loop {
        let consumers = tx.load_consumers(after.as_deref(), PAGE)?;
        let Some(last) = consumers.last() else { break };
        after = Some(last.name.clone());
        for consumer in consumers {
            for generation in 1..=consumer.generation {
                let applications =
                    tx.load_applications(&consumer.name, generation, None, u32::MAX)?;
                for a in applications {
                    let at = format!("consumer {} version {}", consumer.name, a.commit);
                    let (records, _) = tx.load_asset_records(&a.commit)?;
                    let stored = records
                        .iter()
                        .any(|m| m.asset == a.asset && m.partition == a.partition);
                    if !stored && !retained_away(tx, &a.commit)? {
                        report
                            .problems
                            .push(format!("{at}: its materialization is missing"));
                    }
                    if a.state == flow_store_api::consumers::ApplicationState::Admitted
                        && let Some(run) = &a.run
                        && tx.load_run_summary(run)?.is_none()
                    {
                        report
                            .problems
                            .push(format!("{at}: admitted by run {run}, which is missing"));
                    }
                }
            }
        }
    }
    Ok(())
}

/// Every commit that confirmed a consumer's application, in any generation.
fn confirming_commits<T: Tx + ?Sized>(tx: &mut T) -> StoreResult<BTreeSet<String>> {
    let mut out = BTreeSet::new();
    let mut after: Option<String> = None;
    loop {
        let consumers = tx.load_consumers(after.as_deref(), PAGE)?;
        let Some(last) = consumers.last() else { break };
        after = Some(last.name.clone());
        for consumer in consumers {
            for generation in 1..=consumer.generation {
                out.extend(
                    tx.load_applications(&consumer.name, generation, None, u32::MAX)?
                        .into_iter()
                        .filter_map(|a| a.confirmed_commit),
                );
            }
        }
    }
    Ok(out)
}

/// Automation's references: a `dispatched` request names a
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
    confirming: &BTreeSet<String>,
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
    // An empty poll lands nothing: its acceptance has no required output,
    // as at completion (`Envelope` lets an empty capture omit them).
    let mut complete = slots(row)
        .iter()
        .filter(|slot| slot.required)
        .all(|slot| outputs.iter().any(|output| output.slot == slot.slot));
    // Two acceptances keep no required output, as at completion: an empty
    // poll lands nothing, and a consumer's acceptance may report its slot
    // `UNCHANGED` (its confirmed applications name the commit).
    if !complete {
        complete = confirming.contains(&commit)
            || tx
                .load_source_poll(&commit)?
                .is_some_and(|poll| poll.coverage == flow_store_api::sources::PollCoverage::Empty);
    }
    let intact = outputs
        .iter()
        .all(|output| output_intact(output, artifacts) || expired_as_recorded(output));
    report.expired += outputs
        .iter()
        .filter(|output| expired_as_recorded(output))
        .count() as u64;
    if !intact || !complete {
        report
            .problems
            .push(format!("{at}: outputs of {commit} missing or damaged"));
    }
    Ok(())
}

/// An output value retention let go (PC-06): its head and acceptance stay
/// and its bytes are gone on purpose. The schema ties the expiry to the
/// output's open `expired` input record, so the copy keeps it expired,
/// never missing or damaged; consumers wait on that record as on the
/// source, and `rflow artifact-restore` can still put the bytes back.
fn expired_as_recorded(output: &OutputRow) -> bool {
    output.expired_at_ms.is_some() && output.bytes.is_empty()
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
