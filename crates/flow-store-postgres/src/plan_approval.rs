//! Operator approval of exact ordinary plans for the multi-run route.
//!
//! One deployment operator owns policy for a database. An approval is an
//! immutable record keyed by `(namespace, run, revision)` that pins the exact
//! invocation set of one verified plan. A revocation is a separate immutable
//! record. Every claim of an approved run share-locks the approval in the
//! claim transaction and refuses before creating an attempt unless the
//! approval exists, is unrevoked and matches the worker's plan pins.

use super::*;
use flow_model::preview_submission::{approved_plan_pins, is_approved_run, validate_approved_plan};
use flow_store::native_task::local_preview::output_contract;

/// Bound on records returned by one passive status read.
pub const MAX_APPROVAL_RECORDS: i64 = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalState {
    Approved,
    Revoked,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct ApprovalRecord {
    pub namespace: String,
    pub run: String,
    pub revision: String,
    pub plan_pins: String,
    pub task_count: i32,
    pub approved_in: String,
    pub approved_at_ms: i64,
    pub state: ApprovalState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub revoked_in: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub revoked_at_ms: Option<i64>,
}

/// One task of an approved-route run, for a bounded worker report.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApprovedTask {
    pub id: InvocationId,
    pub state: String,
    pub epoch: i64,
    pub attempts: i64,
    pub succeeded: Option<bool>,
    pub bundle: Option<flow_model::result_bundle::ResultBundle>,
}

const RECORD: &str = "SELECT p.namespace, p.run, p.revision, p.plan_pins, p.task_count,
        p.approved_in, p.approved_at_ms, r.revoked_in, r.revoked_at_ms
    FROM flow_native_v1.plan_approval p
    LEFT JOIN flow_native_v1.plan_revocation r USING (namespace, run, revision)";

fn record(row: &Row) -> Result<ApprovalRecord, Error> {
    let revoked_in: Option<String> = row.try_get(7)?;
    Ok(ApprovalRecord {
        namespace: row.try_get(0)?,
        run: row.try_get(1)?,
        revision: row.try_get(2)?,
        plan_pins: row.try_get(3)?,
        task_count: row.try_get(4)?,
        approved_in: row.try_get(5)?,
        approved_at_ms: row.try_get(6)?,
        state: if revoked_in.is_some() {
            ApprovalState::Revoked
        } else {
            ApprovalState::Approved
        },
        revoked_in,
        revoked_at_ms: row.try_get(8)?,
    })
}

fn read_record(
    tx: &mut impl TransactionSql,
    namespace: &str,
    run: &str,
    revision: &str,
) -> Result<Option<ApprovalRecord>, Error> {
    tx.query_opt(
        &format!("{RECORD} WHERE (p.namespace, p.run, p.revision) = ($1, $2, $3)"),
        &[&namespace, &run, &revision],
    )?
    .as_ref()
    .map(record)
    .transpose()
}

/// Claim-time authority. The caller holds the active deployment lock and
/// takes the placement and invocation locks after this returns.
pub(super) fn require_current(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    id: &InvocationId,
    pins: &str,
) -> Result<(), Error> {
    validate(valid_digest(pins))?;
    // A revocation first locks this row FOR UPDATE, so the two serialize.
    let Some(row) = tx.query_opt(
        "SELECT plan_pins FROM flow_native_v1.plan_approval
         WHERE (namespace, run, revision) = ($1, $2, $3) FOR SHARE",
        &[&deployment.namespace, &id.run, &id.revision],
    )?
    else {
        return Err(Error::NotApproved);
    };
    if row.try_get::<_, &str>(0)? != pins {
        return Err(Rejection::Conflict.into());
    }
    // READ COMMITTED: this new statement sees a revocation that committed
    // while the share lock above waited for it.
    let revoked: bool = tx
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM flow_native_v1.plan_revocation
                            WHERE (namespace, run, revision) = ($1, $2, $3))",
            &[&deployment.namespace, &id.run, &id.revision],
        )?
        .try_get(0)?;
    if revoked {
        return Err(Error::NotApproved);
    }
    Ok(())
}

/// Validate a complete plan for the approved route and return its pins.
pub(super) fn plan_pins(tasks: &[PreviewSubmission<'_>]) -> Result<String, Error> {
    validate_approved_plan(tasks)?;
    let contract = output_contract();
    validate(
        tasks
            .iter()
            .all(|task| task.invocation.output_contract == contract),
    )?;
    Ok(approved_plan_pins(tasks)?)
}

/// Install (or verify) the complete invocation set of one approved-route run.
/// Returns whether any invocation was newly inserted.
pub(super) fn submit_in(
    tx: &mut impl TransactionSql,
    tasks: &[PreviewSubmission<'_>],
) -> Result<bool, Error> {
    plan_pins(tasks)?;
    let first = &tasks[0].invocation.id;
    // Serialize plan installation against all inserts; plain reads continue.
    tx.batch_execute("LOCK TABLE flow_native_v1.invocation IN SHARE ROW EXCLUSIVE MODE")?;
    if placement::lock_head_state(tx, false)?.revision.is_some() {
        return Err(Rejection::Conflict.into());
    }
    // A database used for approved runs holds no other route's invocations,
    // so stock single-plan run and resume refuse it and vice versa.
    let row = tx.query_one(
        "SELECT EXISTS (SELECT 1 FROM flow_native_v1.invocation
                        WHERE run !~ '^approved:[a-z0-9][a-z0-9_-]{0,62}$'),
                EXISTS (SELECT 1 FROM flow_native_v1.invocation WHERE run = $1 AND revision <> $2),
                (SELECT count(*) FROM flow_native_v1.invocation WHERE run = $1 AND revision = $2)",
        &[&first.run, &first.revision],
    )?;
    let (foreign, other_revision, existing): (bool, bool, i64) =
        (row.try_get(0)?, row.try_get(1)?, row.try_get(2)?);
    if foreign || other_revision || ordinary_object::exists(tx)? {
        return Err(Rejection::Conflict.into());
    }
    let mut inserted = false;
    for task in tasks {
        let predecessors = canonical_predecessors(&task.invocation.id, task.predecessors)
            .ok_or(Rejection::Invalid)?;
        validate(predecessors == task.predecessors)?;
        inserted |= placement::submit_bound_in(
            tx,
            task.invocation,
            None,
            task.predecessors,
            None,
            None,
            None,
        )?;
    }
    let count: i64 = tx
        .query_one(
            "SELECT count(*) FROM flow_native_v1.invocation WHERE run = $1 AND revision = $2",
            &[&first.run, &first.revision],
        )?
        .try_get(0)?;
    // A partial or larger retained set is a different plan, not this one.
    if count != tasks.len() as i64 || (existing != 0 && existing != count) {
        return Err(Rejection::Conflict.into());
    }
    Ok(inserted)
}

pub(super) fn approve_in(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    tasks: &[PreviewSubmission<'_>],
) -> Result<ApprovalRecord, Error> {
    let pins = plan_pins(tasks)?;
    submit_in(tx, tasks)?;
    let id = &tasks[0].invocation.id;
    tx.execute(
        "INSERT INTO flow_native_v1.plan_approval
            (namespace, run, revision, plan_pins, task_count, approved_in, approved_at_ms)
         VALUES ($1, $2, $3, $4, $5, $6, floor(extract(epoch FROM statement_timestamp()) * 1000)::bigint)
         ON CONFLICT DO NOTHING",
        &[
            &deployment.namespace,
            &id.run,
            &id.revision,
            &pins,
            &(tasks.len() as i32),
            &deployment.incarnation,
        ],
    )?;
    let record =
        read_record(tx, &deployment.namespace, &id.run, &id.revision)?.ok_or(Error::Invariant)?;
    // Approval is idempotent for identical pins; a revocation is final.
    if record.plan_pins != pins || record.task_count != tasks.len() as i32 {
        return Err(Rejection::Conflict.into());
    }
    if record.state == ApprovalState::Revoked {
        return Err(Error::NotApproved);
    }
    Ok(record)
}

pub(super) fn revoke_in(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    run: &str,
    revision: &str,
) -> Result<ApprovalRecord, Error> {
    validate(is_approved_run(run) && valid_digest(revision))?;
    // Wait for claims that already share-locked this approval.
    if tx
        .query_opt(
            "SELECT 1 FROM flow_native_v1.plan_approval
             WHERE (namespace, run, revision) = ($1, $2, $3) FOR UPDATE",
            &[&deployment.namespace, &run, &revision],
        )?
        .is_none()
    {
        return Err(Error::NotApproved);
    }
    tx.execute(
        "INSERT INTO flow_native_v1.plan_revocation
            (namespace, run, revision, revoked_in, revoked_at_ms)
         VALUES ($1, $2, $3, $4, floor(extract(epoch FROM statement_timestamp()) * 1000)::bigint)
         ON CONFLICT DO NOTHING",
        &[
            &deployment.namespace,
            &run,
            &revision,
            &deployment.incarnation,
        ],
    )?;
    read_record(tx, &deployment.namespace, run, revision)?.ok_or(Error::Invariant)
}

pub(super) fn records_in(
    tx: &mut impl TransactionSql,
    namespace: &str,
) -> Result<Vec<ApprovalRecord>, Error> {
    let rows = tx.query(
        &format!("{RECORD} WHERE p.namespace = $1 ORDER BY p.run, p.revision LIMIT $2"),
        &[&namespace, &MAX_APPROVAL_RECORDS],
    )?;
    rows.iter().map(record).collect()
}

#[cfg(all(unix, feature = "unix-control"))]
fn selected(runs: &[(&str, &str)]) -> Result<(Vec<String>, Vec<String>), Error> {
    validate(
        !runs.is_empty()
            && runs.len() <= 16
            && runs
                .iter()
                .all(|(run, revision)| is_approved_run(run) && valid_digest(revision)),
    )?;
    Ok(runs
        .iter()
        .map(|(run, revision)| ((*run).to_owned(), (*revision).to_owned()))
        .unzip())
}

#[cfg(all(unix, feature = "unix-control"))]
/// Whether the selected runs still need supervision: an active dispatch, or
/// a queued invocation in an admissible run whose predecessors succeeded.
pub(super) fn has_work_in(
    tx: &mut impl TransactionSql,
    supervised: &[(&str, &str)],
    admissible: &[(&str, &str)],
) -> Result<bool, Error> {
    let (runs, revisions) = selected(supervised)?;
    let (ready_runs, ready_revisions) = if admissible.is_empty() {
        (vec![], vec![])
    } else {
        selected(admissible)?
    };
    Ok(tx
        .query_one(
            "SELECT EXISTS (
                SELECT 1 FROM flow_native_v1.attempt a
                JOIN unnest($1::text[], $2::text[]) s(run, revision) USING (run, revision)
                WHERE a.state = 'active'
             ) OR EXISTS (
                SELECT 1 FROM flow_native_v1.invocation i
                JOIN unnest($3::text[], $4::text[]) s(run, revision) USING (run, revision)
                WHERE i.state = 'ready' AND NOT EXISTS (
                    SELECT 1 FROM pg_catalog.unnest(i.predecessors) p(task)
                    WHERE NOT COALESCE((
                        SELECT c.succeeded FROM flow_native_v1.acceptance c
                        WHERE (c.run, c.revision, c.task) = (i.run, i.revision, p.task)
                    ), false))
             )",
            &[&runs, &revisions, &ready_runs, &ready_revisions],
        )?
        .try_get(0)?)
}

#[cfg(all(unix, feature = "unix-control"))]
/// Read every task of the selected runs (each at most 64 tasks).
pub(super) fn snapshot_in(
    tx: &mut impl TransactionSql,
    namespace: &str,
    runs: &[(&str, &str)],
) -> Result<Vec<ApprovedTask>, Error> {
    let (runs, revisions) = selected(runs)?;
    let rows = tx.query(
        "SELECT i.run, i.revision, i.task, i.state, i.epoch,
                (SELECT count(*) FROM flow_native_v1.attempt a
                 WHERE (a.run, a.revision, a.task) = (i.run, i.revision, i.task)),
                c.succeeded, c.outcome, c.bundle
         FROM flow_native_v1.invocation i
         JOIN unnest($1::text[], $2::text[]) s(run, revision) USING (run, revision)
         LEFT JOIN flow_native_v1.acceptance c USING (run, revision, task)
         ORDER BY i.run, i.revision, i.task LIMIT 1024",
        &[&runs, &revisions],
    )?;
    rows.iter()
        .map(|row| {
            let id = invocation_id(row);
            validate(id.is_valid())?;
            let bundle: Option<&[u8]> = row.try_get(8)?;
            let bundle = match bundle {
                Some(bytes) => {
                    let decoded = bundle::decode_bytes(bytes, row.try_get(7)?, namespace)?;
                    if !decoded.is_inline_ordinary() {
                        return Err(Error::Invariant);
                    }
                    Some(decoded)
                }
                None => None,
            };
            Ok(ApprovedTask {
                id,
                state: row.try_get(3)?,
                epoch: row.try_get(4)?,
                attempts: row.try_get(5)?,
                succeeded: row.try_get(6)?,
                bundle,
            })
        })
        .collect()
}

/// Inactive-restore validation: each approval pins exactly its retained
/// invocations, and no approved-route run has an attempt without approval.
pub(super) fn validate_history(tx: &mut impl TransactionSql, namespace: &str) -> Result<(), Error> {
    let unapproved_attempt: bool = tx
        .query_one(
            "SELECT EXISTS (
                SELECT 1 FROM flow_native_v1.attempt a
                WHERE a.run ~ '^approved:' AND NOT EXISTS (
                    SELECT 1 FROM flow_native_v1.plan_approval p
                    WHERE (p.namespace, p.run, p.revision) = ($1, a.run, a.revision)))
             OR EXISTS (SELECT 1 FROM flow_native_v1.plan_approval WHERE namespace <> $1)",
            &[&namespace],
        )?
        .try_get(0)?;
    if unapproved_attempt {
        return Err(Error::Invariant);
    }
    let approvals = tx.query(
        "SELECT run, revision, plan_pins, task_count FROM flow_native_v1.plan_approval
         WHERE namespace = $1 ORDER BY run, revision",
        &[&namespace],
    )?;
    for approval in approvals {
        let run: String = approval.try_get(0)?;
        let revision: String = approval.try_get(1)?;
        let pins: &str = approval.try_get(2)?;
        let count: i32 = approval.try_get(3)?;
        let rows = tx.query(
            "SELECT task, definition, inputs, output_contract, retry_safe, predecessors,
                    placement IS NULL AND scope_count = 0 AND required_outputs IS NULL
                    AND capture_contract IS NULL AND consumption_contract IS NULL
                    AND protected_binding IS NULL AND protected_consumption IS NULL
                    AND NOT gated_dispatch AND NOT once_only AND ordinary_retry_delay_ms IS NULL
                    AND deadline_at_ms IS NULL AND NOT checkpoint_v1 AND NOT named_only
                    AND named_returns IS NULL
             FROM flow_native_v1.invocation WHERE run = $1 AND revision = $2
             ORDER BY task LIMIT 65",
            &[&run, &revision],
        )?;
        let mut invocations = Vec::with_capacity(rows.len());
        let mut edges = Vec::with_capacity(rows.len());
        for row in &rows {
            if !row.try_get::<_, bool>(6)? {
                return Err(Error::Invariant);
            }
            invocations.push(Invocation {
                id: InvocationId {
                    run: run.clone(),
                    revision: revision.clone(),
                    task: row.try_get(0)?,
                },
                definition: row.try_get(1)?,
                inputs: row.try_get(2)?,
                output_contract: row.try_get(3)?,
                loss_policy: if row.try_get(4)? {
                    LossPolicy::RetrySafe
                } else {
                    LossPolicy::Hold
                },
            });
            edges.push(row.try_get::<_, Vec<String>>(5)?);
        }
        let submissions: Vec<_> = invocations
            .iter()
            .zip(&edges)
            .map(|(invocation, predecessors)| PreviewSubmission {
                invocation,
                predecessors,
                retry: None,
            })
            .collect();
        if rows.len() != count as usize
            || submissions.is_empty()
            || approved_plan_pins(&submissions).ok().as_deref() != Some(pins)
            || submissions
                .iter()
                .any(|task| !task.invocation.is_valid() || task.invocation.definition != revision)
        {
            return Err(Error::Invariant);
        }
    }
    Ok(())
}

impl PostgresTasks {
    /// Submit one complete approved-route plan without approving it.
    /// Resubmitting identical pins is a no-op; any difference refuses.
    pub fn submit_approved_run(&mut self, tasks: &[PreviewSubmission<'_>]) -> Result<bool, Error> {
        self.command(|tx| submit_in(tx, tasks))
    }

    /// Deployment operator: submit if needed and approve the exact plan.
    pub fn approve_run(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
    ) -> Result<ApprovalRecord, Error> {
        let deployment = self.deployment.clone();
        self.command(|tx| approve_in(tx, &deployment, tasks))
    }

    /// Deployment operator: revoke one approval. Later claims refuse; an
    /// attempt admitted before the revocation keeps its fence.
    pub fn revoke_run(&mut self, run: &str, revision: &str) -> Result<ApprovalRecord, Error> {
        let deployment = self.deployment.clone();
        self.command(|tx| revoke_in(tx, &deployment, run, revision))
    }

    /// Passive read of retained approvals, including on an inactive copy.
    pub fn approved_runs(&self) -> Result<Vec<ApprovalRecord>, Error> {
        let namespace = self.deployment.namespace.clone();
        self.inspect(|tx| records_in(tx, &namespace))
    }

    /// Claim one task of an approved run. `pins` is the worker's digest of
    /// its exact operator-supplied plan; `expected` is that plan's task.
    pub fn claim_approved(
        &mut self,
        expected: PreviewSubmission<'_>,
        pins: &str,
        worker_incarnation: &str,
        lease_ms: u32,
    ) -> Result<Option<Admission>, Error> {
        validate(is_approved_run(&expected.invocation.id.run))?;
        let id = &expected.invocation.id;
        let Some(request) = protected::ClaimRequest::new(
            id,
            worker_incarnation,
            lease_ms,
            protected::ClaimRoute::Approved(pins),
        )?
        else {
            return Ok(None);
        };
        let deployment = self.deployment.clone();
        self.command(|tx| request.decide_with_submission(tx, &deployment, Some(expected)))
    }
}
