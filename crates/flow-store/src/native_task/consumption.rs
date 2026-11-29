//! Destination-confirmed progress; this does not implement protected dispatch.
use super::*;
use flow_model::{
    native_consumption::{
        ConsumptionConfirmation, ConsumptionScope, DestinationEvidence, contract_digest,
    },
    native_selection::CaptureSelectionRequest,
    protected_admission::WriteSet,
};

/// Point observation at the configured artifact store, not a retention decision.
#[cfg(target_os = "linux")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InputAvailability {
    Verified,
    Missing,
    Unverified,
}

#[cfg(target_os = "linux")]
#[derive(Debug, PartialEq, Eq)]
pub struct PendingInputAvailability {
    pub selection: flow_model::native_selection::PendingCaptureSelection,
    /// One observation per materialization, in selection order.
    pub observations: Vec<(String, InputAvailability)>,
}

impl SqliteTaskStore {
    /// Check only pending inputs. No SQL snapshot stays open during verification.
    /// The budget covers declared bytes plus one EOF probe per input.
    #[cfg(target_os = "linux")]
    pub fn inspect_pending_local_inputs(
        &self,
        request: &CaptureSelectionRequest<'_>,
        artifacts: &crate::native_artifacts::LocalArtifacts,
        byte_limit: u64,
        deadline: std::time::Instant,
    ) -> Result<PendingInputAvailability> {
        let selection = self.plan_pending_capture_inputs(request)?;
        let inputs = || {
            selection
                .batches()
                .iter()
                .flat_map(|batch| &batch.batch.materializations)
        };
        let mut budget = byte_limit;
        for input in inputs() {
            budget = budget
                .checked_sub(input.artifact.byte_count())
                .and_then(|left| left.checked_sub(1))
                .ok_or(CommandError::Artifact(flow_model::Error("RESOURCE_LIMIT")))?;
        }
        let mut observations = Vec::new();
        for input in inputs() {
            let availability = match artifacts.observe_exact(&input.artifact, deadline) {
                Ok(true) => InputAvailability::Verified,
                Ok(false) => InputAvailability::Missing,
                Err(error @ flow_model::Error("ARTIFACT_DEADLINE")) => {
                    return Err(CommandError::Artifact(error));
                }
                Err(_) => InputAvailability::Unverified,
            };
            observations.push((input.id.clone(), availability));
        }
        Ok(PendingInputAvailability {
            selection,
            observations,
        })
    }

    /// Read pending inputs from one bounded capture scan and consumption snapshot.
    pub fn plan_pending_capture_inputs(
        &self,
        request: &CaptureSelectionRequest<'_>,
    ) -> Result<flow_model::native_selection::PendingCaptureSelection> {
        require(request.is_valid() && request.exact_inputs.is_none())?;
        let namespace = &self.deployment.namespace;
        let scope = ConsumptionScope::new(
            namespace,
            request.consumer,
            request.target,
            request.target_incarnation,
            request.generation,
        )
        .map_err(CommandError::Selection)?;
        let tx = self.conn.unchecked_transaction()?;
        // capture_batches uses this same connection and read transaction.
        let page =
            self.capture_batches(request.source, request.cut, request.after, request.limit)?;
        let ids: Vec<_> = page
            .batches
            .iter()
            .flat_map(|batch| &batch.materializations)
            .map(|m| m.id.as_str())
            .collect();
        let keys = serde_json::to_string(&ids).map_err(|_| CommandError::Format)?;
        let confirmed = {
            let mut query = tx.prepare(
                "SELECT materialization FROM consumed_input WHERE scope = ?1
                AND materialization IN (SELECT value FROM json_each(?2))",
            )?;
            query
                .query_map(params![scope.digest(), keys], |row| row.get(0))?
                .collect::<rusqlite::Result<_>>()?
        };
        tx.commit()?;
        flow_model::native_selection::PendingCaptureSelection::from_scan(
            namespace, request, page, &confirmed,
        )
        .map_err(CommandError::Selection)
    }

    /// Pin a store-read selection and operation with declared destination writes.
    /// This invocation is for confirmation only: the planner must resolve the
    /// scopes to the actual target, and a native claim must never be used by
    /// the adapter as authority to dispatch or repeat destination work.
    pub fn submit_consumption(
        &mut self,
        invocation: &Invocation,
        request: &CaptureSelectionRequest<'_>,
        operation: &str,
        writes: &WriteSet,
    ) -> Result<()> {
        let selection = self.plan_capture_inputs(request)?;
        let pin = contract_digest(&selection, operation).map_err(CommandError::Selection)?;
        require(invocation.inputs == selection.digest() && invocation.output_contract == pin)?;
        self.submit_bound(
            invocation,
            None,
            &[],
            Some(writes),
            None,
            Some(placement::CompletionPin::Consumption(&pin)),
        )
    }

    /// `verify` is a trusted destination adapter: it must confirm the original
    /// operation, exact applied inputs and receipt against the destination's
    /// durable record. It runs outside SQL and must not dispatch or retry work.
    pub fn complete_consumption(
        &mut self,
        completion: &Completion,
        request: &CaptureSelectionRequest<'_>,
        evidence: &DestinationEvidence<'_>,
        verify: impl FnOnce(&ConsumptionConfirmation) -> std::result::Result<(), flow_model::Error>,
    ) -> Result<Receipt> {
        require(
            valid_fence(&completion.fence)
                && valid_key(&completion.commit)
                && completion.status == OutcomeStatus::Succeeded,
        )?;
        let selection = self.plan_capture_inputs(request)?;
        let confirmation = ConsumptionConfirmation::for_selection(&selection, evidence)
            .map_err(CommandError::Selection)?;
        require(confirmation.outcome_digest() == completion.outcome)?;
        if lookup(&self.conn, &self.deployment.namespace, &completion.commit)?.is_none() {
            verify(&confirmation).map_err(|_| {
                CommandError::Selection(flow_model::Error("DESTINATION_CONFIRMATION_FAILED"))
            })?;
        }
        self.complete_evidence(completion, None, None, Some(&confirmation))
    }

    /// Exact confirmation progress, not a dispatch grant or retention decision.
    pub fn consumed_input(
        &self,
        scope: &ConsumptionScope,
        materialization: &str,
    ) -> Result<Option<String>> {
        require(scope.application_digest(materialization).is_ok())?;
        lookup_input(&self.conn, &scope.digest(), materialization)
    }
}

pub(super) fn read_contract(conn: &Connection, id: &InvocationId) -> Result<Option<String>> {
    Ok(conn.query_row(
        "SELECT consumption_contract FROM invocation WHERE (run,revision,task) = (?1,?2,?3)",
        params![id.run, id.revision, id.task],
        |row| row.get(0),
    )?)
}

fn lookup_input(conn: &Connection, scope: &str, id: &str) -> Result<Option<String>> {
    Ok(conn
        .query_row(
            "SELECT commit_id FROM consumed_input WHERE scope = ?1 AND materialization = ?2",
            params![scope, id],
            |row| row.get(0),
        )
        .optional()?)
}

pub(super) fn validate_completion(
    conn: &Connection,
    completion: &Completion,
    confirmation: Option<&ConsumptionConfirmation>,
) -> Result<()> {
    let id = &completion.fence.invocation;
    let pinned = read_contract(conn, id)?;
    let Some(confirmation) = confirmation else {
        if pinned.is_some() && completion.status == OutcomeStatus::Succeeded {
            return Err(Rejection::Conflict.into());
        }
        return Ok(());
    };
    let invocation = read_invocation(conn, id)?
        .ok_or(CommandError::Format)?
        .invocation;
    let expected = confirmation.contract_digest();
    if pinned.as_deref() != Some(&expected)
        || invocation.output_contract != expected
        || invocation.inputs != confirmation.selection_digest()
    {
        return Err(Rejection::Conflict.into());
    }
    let scope = confirmation.scope().digest();
    for input in confirmation.applied() {
        if lookup_input(conn, &scope, input)?.is_some() {
            return Err(Rejection::Conflict.into());
        }
    }
    Ok(())
}

pub(super) fn record(
    conn: &Connection,
    commit: &str,
    confirmation: &ConsumptionConfirmation,
) -> Result<()> {
    let scope = confirmation.scope().digest();
    let mut insert = conn.prepare("INSERT INTO consumed_input VALUES (?1,?2,?3)")?;
    for input in confirmation.applied() {
        insert.execute(params![scope, input, commit])?;
    }
    Ok(())
}

#[cfg(target_os = "linux")]
pub(super) fn validate_history(conn: &Connection, namespace: &str) -> Result<()> {
    let invalid: bool = conn.query_row("SELECT EXISTS (
        SELECT 1 FROM invocation WHERE consumption_contract IS NOT NULL AND consumption_contract != output_contract
        UNION ALL SELECT 1 FROM accepted a JOIN invocation i USING (run,revision,task)
            WHERE (a.consumption IS NOT NULL) != (a.succeeded = 1 AND i.consumption_contract IS NOT NULL)
        UNION ALL SELECT 1 FROM consumed_input c JOIN accepted a USING (commit_id) WHERE a.consumption IS NULL)", [], |row| row.get(0))?;
    if invalid {
        return Err(CommandError::Format);
    }
    let mut query = conn.prepare("SELECT a.commit_id, a.consumption, a.digest, i.inputs, i.consumption_contract,
        (SELECT count(*) FROM consumed_input c WHERE c.commit_id = a.commit_id)
        FROM accepted a JOIN invocation i USING (run,revision,task) WHERE a.consumption IS NOT NULL")?;
    let mut rows = query.query([])?;
    while let Some(row) = rows.next()? {
        let commit: String = row.get(0)?;
        let raw: String = row.get(1)?;
        let confirmation = ConsumptionConfirmation::parse_retained(&raw, namespace)
            .map_err(|_| CommandError::Format)?;
        if confirmation.outcome_digest() != row.get::<_, String>(2)?
            || confirmation.selection_digest() != row.get::<_, String>(3)?
            || confirmation.contract_digest() != row.get::<_, String>(4)?
            || confirmation.applied().len() as i64 != row.get::<_, i64>(5)?
        {
            return Err(CommandError::Format);
        }
        let scope = confirmation.scope().digest();
        for input in confirmation.applied() {
            if lookup_input(conn, &scope, input)?.as_deref() != Some(commit.as_str()) {
                return Err(CommandError::Format);
            }
        }
    }
    Ok(())
}
