//! A sealed capture declaration for the original scheduled occurrence.

use super::*;
use crate::native_task::{Receipt, checkpoint, coverage, lookup, write_scope};
use flow_model::native_task::{Checkpoint, EmptyCapture, InvocationId, valid_digest};

const EMPTY_INPUTS: &str = "rustflow/scheduled-empty-capture-inputs/v1";
pub(super) const BATCH_INPUTS: &str = "rustflow/scheduled-orders-batch-inputs/v1";

/// Prepared evidence from a trusted source reader. The published cut must be
/// built for the same deployment, occurrence, predecessor and empty outcome.
pub struct ScheduledEmptyCapture<'a> {
    pub predecessor: &'a Checkpoint,
    pub capture: &'a EmptyCapture,
}

impl ScheduledEmptyCapture<'_> {
    /// Build a cut for one exact occurrence. The reader definition is
    /// supplied by the trusted caller.
    pub fn cut(
        &self,
        deployment: &Deployment,
        trigger: &str,
        request_key: &str,
        task: &str,
        definition: &str,
    ) -> Result<CatalogTaskCut> {
        let run = trigger_run_id(&deployment.namespace, trigger, request_key)
            .ok_or(Rejection::Invalid)?;
        let cut = CatalogTaskCut {
            task: task.into(),
            definition: definition.into(),
            inputs: self.input_pin(deployment, &run, task)?,
            output_contract: checkpoint::scheduled_empty_output_pin().into(),
        };
        require(cut.digest().is_some() && !batch_cut(&cut))?;
        Ok(cut)
    }

    fn input_pin(&self, deployment: &Deployment, run: &str, task: &str) -> Result<String> {
        let outcome = self.capture.outcome_digest().ok_or(Rejection::Invalid)?;
        require(matches_predecessor(self.capture, self.predecessor))?;
        input_pin(
            EMPTY_INPUTS,
            deployment,
            run,
            task,
            self.predecessor,
            &outcome,
        )
    }

    pub(super) fn check(
        &self,
        expected: &Deployment,
        active: &Deployment,
        task: &Invocation,
    ) -> Result<()> {
        if expected != active
            || !checkpoint::scheduled_empty_contract(&task.output_contract)
            || task.definition == blob_digest(PRIVATE_BATCH_DEFINITION)
            || task.definition == checkpoint::scheduled_batch_definition()
            || task.inputs != self.input_pin(active, &task.id.run, &task.id.task)?
        {
            return Err(Rejection::Conflict.into());
        }
        Ok(())
    }

    pub(super) fn check_predecessor(&self, tx: &Connection) -> Result<()> {
        check_predecessor(tx, self.capture, self.predecessor)
    }
}

impl SqliteTaskStore {
    pub fn cancel_scheduled_empty_capture(
        &mut self,
        deployment: &Deployment,
        schedule: &DailyCivilSchedule<'_>,
        occurrence: &PendingScheduleOccurrence,
        capture: &ScheduledEmptyCapture<'_>,
        reason: &str,
        charge: &mut impl FnMut(usize) -> std::result::Result<(), flow_model::Error>,
    ) -> Result<()> {
        self.cancel_pending_capture(
            schedule,
            occurrence,
            OccurrenceRoot::Empty {
                deployment,
                request: &occurrence.request,
                capture,
            },
            reason,
            charge,
        )
    }

    /// Admit and acknowledge the original occurrence in one native write.
    /// Only a fresh admission is positive; resolve an ambiguous response with
    /// `lookup_scheduled_empty_capture_admission` rather than retrying launch.
    pub fn admit_scheduled_empty_capture(
        &mut self,
        deployment: &Deployment,
        schedule: &DailyCivilSchedule<'_>,
        occurrence: &PendingScheduleOccurrence,
        capture: &ScheduledEmptyCapture<'_>,
        charge: &mut impl FnMut(usize) -> std::result::Result<(), flow_model::Error>,
    ) -> Result<ScheduleAdmission> {
        require(!sealed_json_cut(schedule.target()))?;
        self.admit_occurrence(
            schedule,
            &occurrence.evaluation_id,
            &occurrence.request.key,
            OccurrenceRoot::Empty {
                deployment,
                request: &occurrence.request,
                capture,
            },
            charge,
        )
    }

    /// Resolve the original declaration without rereading the source or
    /// checking the latest source head. A match is metadata, not a launch grant.
    pub fn lookup_scheduled_empty_capture_admission(
        &self,
        deployment: &Deployment,
        schedule: &DailyCivilSchedule<'_>,
        occurrence: &PendingScheduleOccurrence,
        capture: &ScheduledEmptyCapture<'_>,
    ) -> Result<Option<InvocationId>> {
        self.lookup_occurrence_admission(
            schedule,
            occurrence,
            OccurrenceRoot::Empty {
                deployment,
                request: &occurrence.request,
                capture,
            },
        )
    }
}

pub(super) fn check_empty_retained(
    tx: &Connection,
    task: &Invocation,
    registration: &Registration,
    admission: &RetainedAdmission,
) -> Result<()> {
    if registration.latest.as_deref() != Some(admission.key.as_str())
        || admission.ordinal != 1
        || coverage::read_contract(tx, &task.id)?.is_some()
        || checkpoint::read_contract(tx, &task.id)?.is_some()
        || !write_scope::matches_declaration(tx, &task.id, None)?
    {
        return Err(Rejection::Conflict.into());
    }
    check_root_shape(tx, task, 0)
}

/// Validate historical evidence using the accepting incarnation and the
/// predecessor at the original source revision, never the current head.
pub(super) fn validate_settled(
    tx: &Connection,
    namespace: &str,
    task: &Invocation,
    registration: &Registration,
    admission: &RetainedAdmission,
    trigger: &str,
) -> Result<Receipt> {
    if admission.ordinal != 1 || registration.latest.as_ref() != Some(&admission.key) {
        return Err(CommandError::Format);
    }
    let id = &task.id;
    let commit: String = tx
        .query_row(
            "SELECT a.commit_id FROM accepted a JOIN source_capture c USING (commit_id)
             WHERE (a.run, a.revision, a.task) = (?1, ?2, ?3) AND a.succeeded = 1",
            params![id.run, id.revision, id.task],
            |row| row.get(0),
        )
        .optional()?
        .ok_or(Rejection::Conflict)?;
    let receipt = lookup(tx, namespace, &commit)?.ok_or(CommandError::Format)?;
    let completion = &receipt.completion;
    let capture = checkpoint::lookup_capture(tx, &commit)?.ok_or(CommandError::Format)?;
    if task.definition == super::scheduled_sealed_json::definition() {
        super::scheduled_sealed_json::require_position(tx, trigger, &capture)?;
        require(commit == format!("{}:accepted", id.run))?;
    }
    let predecessor = Checkpoint {
        revision: capture.expected_revision,
        cursor: tx
            .query_row(
                "SELECT cursor FROM source_capture WHERE (source, revision) = (?1, ?2)",
                params![capture.source, capture.expected_revision],
                |row| row.get(0),
            )
            .optional()?,
    };
    let deployment = &completion.fence.deployment;
    if !valid_key(&commit) || completion.fence.epoch != 1 {
        return Err(CommandError::Format);
    }
    if task.definition == checkpoint::scheduled_batch_definition()
        || (task.definition == super::scheduled_sealed_json::definition()
            && !checkpoint::scheduled_empty_contract(&task.output_contract))
    {
        let bundle =
            SqliteTaskStore::read_bundle_at(tx, namespace, &commit)?.ok_or(CommandError::Format)?;
        let outputs = coverage::read_contract(tx, id)?.ok_or(CommandError::Format)?;
        let outputs = flow_model::result_bundle::MaterializedOutputContract::parse(&outputs)
            .map_err(|_| CommandError::Format)?;
        if capture
            .batch_outcome_digest(&bundle.outcome_digest())
            .as_deref()
            != Some(completion.outcome.as_str())
        {
            return Err(CommandError::Format);
        }
        super::scheduled_batch::Binding {
            deployment,
            predecessor: &predecessor,
            capture: &capture,
            outputs: &outputs,
            bundle: &bundle,
        }
        .check(deployment, task)?
        .check_retained(tx, task)?;
    } else {
        if capture.outcome_digest().as_deref() != Some(&completion.outcome) {
            return Err(CommandError::Format);
        }
        ScheduledEmptyCapture {
            predecessor: &predecessor,
            capture: &capture,
        }
        .check(deployment, deployment, task)?;
        check_empty_retained(tx, task, registration, admission)?;
    }
    Ok(receipt)
}

/// Prove a selected stock batch from its original occurrence and declaration.
/// Unlike schedule restore, this point read does not require unrelated work
/// to settle or the file to be active under the accepting incarnation.
pub(in crate::native_task) fn read_stock_batch_asset(
    tx: &Connection,
    receipt: &Receipt,
    task: &Invocation,
) -> Result<String> {
    let completion = &receipt.completion;
    let fence = &completion.fence;
    let id = &fence.invocation;
    require(task.id == *id && task.definition == checkpoint::scheduled_batch_definition())?;
    read_settled_occurrence(tx, receipt, task)?;
    let asset = tx
        .query_row(
            "SELECT d.name FROM accepted a JOIN source_capture c USING (commit_id)
            JOIN invocation i USING (run, revision, task)
            JOIN attempt t USING (run, revision, task, epoch)
            JOIN worker w ON w.incarnation = t.worker AND w.deployment = t.deployment
            JOIN deployment_history h ON h.incarnation = t.deployment
            LEFT JOIN deployment_history next ON next.sequence = h.sequence + 1
            JOIN write_reservation r USING (run, revision, task, epoch)
            JOIN declared_write d USING (run, revision, task)
            JOIN outcome_outbox o USING (commit_id)
            WHERE a.commit_id = ?1 AND a.succeeded = 1 AND a.captured = 1 AND a.bundled = 1
                AND a.consumption IS NULL AND a.reconciled = 0 AND a.named_bundle = 0
                AND c.batch_digest IS NOT NULL AND t.epoch = 1 AND t.state = 'accepted'
                AND i.epoch = t.epoch AND i.state = 'accepted' AND r.released = 1
                AND t.dispatch_gate IS NULL AND i.deadline_at_ms IS NULL
                AND d.kind = 'asset' AND d.slice = ''
                AND r.generation > h.generation_floor
                AND (next.sequence IS NULL OR r.generation <= next.generation_floor)",
            [&completion.commit],
            |row| row.get(0),
        )
        .optional()?
        .ok_or(CommandError::Format)?;
    Ok(asset)
}

/// Exact passive occurrence provenance, with no scheduling or launch authority.
#[doc(hidden)]
#[derive(Debug, PartialEq, Eq)]
pub struct SealedJsonOccurrenceEvidence {
    pub trigger: String,
    pub evaluation: String,
    pub request: String,
    pub target_cut: String,
    pub schedule_pin: String,
    pub admission_pin: String,
    pub due_utc: i64,
    pub observed_utc: i64,
}

pub(in crate::native_task) fn read_sealed_json_occurrence_evidence(
    tx: &Connection,
    receipt: &Receipt,
    task: &Invocation,
) -> Result<SealedJsonOccurrenceEvidence> {
    require(task.definition == super::scheduled_sealed_json::definition())?;
    let (trigger, registration, admission) = read_settled_occurrence(tx, receipt, task)?;
    let evaluation =
        read_evaluation(tx, &trigger, &admission.evaluation_id)?.ok_or(CommandError::Format)?;
    let (due_utc, observed_utc) = flow_core::schedule::single_day_request_times(
        &registration.pin,
        &registration.digest,
        &evaluation,
        &admission.key,
    )
    .ok_or(CommandError::Format)?;
    Ok(SealedJsonOccurrenceEvidence {
        trigger,
        evaluation: admission.evaluation_id,
        request: admission.key,
        target_cut: registration.digest,
        schedule_pin: format!("sha256:{}", flow_model::identity::hex(&registration.pin)),
        admission_pin: format!("sha256:{}", flow_model::identity::hex(&admission.evidence)),
        due_utc,
        observed_utc,
    })
}

fn read_settled_occurrence(
    tx: &Connection,
    receipt: &Receipt,
    task: &Invocation,
) -> Result<(String, Registration, RetainedAdmission)> {
    let fence = &receipt.completion.fence;
    let id = &fence.invocation;
    let namespace = &fence.deployment.namespace;
    require(task.id == *id)?;
    let (trigger, admission) = tx
        .query_row(
            "SELECT r.trigger_key, a.ordinal, a.request_key, a.evaluation_id, a.evidence
             FROM trigger_logical_run r JOIN daily_schedule_admission a USING (trigger_key, request_key)
             WHERE r.run_id = ?1",
            [&id.run],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    RetainedAdmission {
                        ordinal: row.get(1)?,
                        key: row.get(2)?,
                        evaluation_id: row.get(3)?,
                        evidence: row.get(4)?,
                    },
                ))
            },
        )
        .optional()?
        .ok_or(CommandError::Format)?;
    let registration = read_registration(tx, &trigger)?.ok_or(CommandError::Format)?;
    admission.check_retained(tx, namespace, &trigger, &registration)?;
    let binding = read_binding(tx, &trigger, &admission.key)?.ok_or(CommandError::Format)?;
    let cut = read_cut(tx, &registration.digest)?.ok_or(CommandError::Format)?;
    let run = trigger_run_id(namespace, &trigger, &admission.key).ok_or(CommandError::Format)?;
    let (root, placement) = catalog_root(&cut, &run)?;
    if binding.pending || binding.run_id.as_deref() != Some(&run) || root != *task {
        return Err(CommandError::Format);
    }
    check_planned(tx, &root, &placement)?;
    if &validate_settled(tx, namespace, &root, &registration, &admission, &trigger)? != receipt {
        return Err(Rejection::Conflict.into());
    }
    Ok((trigger, registration, admission))
}

pub(in crate::native_task) fn matches_capture_completion(
    tx: &Connection,
    task: &Invocation,
    deployment: &Deployment,
    predecessor: &Checkpoint,
    outcome: &str,
) -> Result<bool> {
    let id = &task.id;
    let domain = match task.definition.as_str() {
        definition if definition == checkpoint::scheduled_batch_definition() => BATCH_INPUTS,
        definition
            if definition == super::scheduled_sealed_json::definition()
                && !checkpoint::scheduled_empty_contract(&task.output_contract) =>
        {
            super::scheduled_sealed_json::BATCH_INPUTS
        }
        _ => EMPTY_INPUTS,
    };
    if task.inputs != input_pin(domain, deployment, &id.run, &id.task, predecessor, outcome)? {
        return Ok(false);
    }
    has_capture_admission(tx, id)
}

pub(in crate::native_task) fn has_capture_admission(
    tx: &Connection,
    id: &InvocationId,
) -> Result<bool> {
    // Quoting the reserved pin on an unrelated direct submission cannot
    // manufacture the matching native occurrence acknowledgement.
    Ok(tx.query_row(
        "SELECT EXISTS (
            SELECT 1 FROM trigger_logical_run r
            JOIN daily_schedule_admission a USING (trigger_key, request_key)
            JOIN daily_schedule_registration s USING (trigger_key)
            JOIN trigger_request_intent i USING (trigger_key, request_key)
            JOIN catalog_task_cut c ON c.digest = s.target_digest
            WHERE r.run_id = ?1 AND s.target_digest = ?2 AND c.task = ?3
              AND i.pending = 0 AND s.latest_request = r.request_key AND a.ordinal = 1
        )",
        params![id.run, id.revision, id.task],
        |row| row.get(0),
    )?)
}

pub(super) fn matches_predecessor(capture: &EmptyCapture, predecessor: &Checkpoint) -> bool {
    capture.expected_revision == predecessor.revision
        && match &predecessor.cursor {
            None => predecessor.revision == 0,
            Some(cursor) => predecessor.revision > 0 && valid_digest(cursor),
        }
}

pub(super) fn check_predecessor(
    tx: &Connection,
    capture: &EmptyCapture,
    predecessor: &Checkpoint,
) -> Result<()> {
    if &checkpoint::read_checkpoint(tx, &capture.source)? != predecessor {
        return Err(Rejection::Stale.into());
    }
    Ok(())
}

pub(super) fn input_pin(
    domain: &str,
    deployment: &Deployment,
    run: &str,
    task: &str,
    predecessor: &Checkpoint,
    outcome: &str,
) -> Result<String> {
    let bytes = serde_json::to_vec(&(
        domain,
        &deployment.namespace,
        &deployment.incarnation,
        run,
        task,
        predecessor.revision,
        &predecessor.cursor,
        outcome,
    ))
    .map_err(|_| Rejection::Invalid)?;
    Ok(blob_digest(&bytes))
}

pub(super) fn check_root_shape(tx: &Connection, task: &Invocation, scope_count: i64) -> Result<()> {
    let id = &task.id;
    let matches = tx.query_row(
        "SELECT scope_count = ?4 AND epoch <= 1 AND retry_delay_ms IS NULL
            AND named_only = 0 AND protected_binding IS NULL AND consumption_contract IS NULL
            AND once_only = 0 AND gated_dispatch = 0 AND origin_required = 0
         FROM invocation WHERE (run, revision, task) = (?1, ?2, ?3)",
        params![id.run, id.revision, id.task, scope_count],
        |row| row.get::<_, bool>(0),
    )?;
    if !matches {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

#[cfg(test)]
mod tests;
