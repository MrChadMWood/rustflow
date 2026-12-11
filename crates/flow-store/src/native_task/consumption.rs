//! Destination-confirmed progress; this does not implement protected dispatch.
use super::*;
use flow_model::{
    native_consumption::{
        CombinedConsumptionContract, ConsumptionConfirmation, ConsumptionScope,
        DestinationEvidence, HeldConsumption, ProtectedConsumptionCommands,
        ProtectedConsumptionHistory, ProtectedConsumptionIntent, contract_digest,
        protected_admission,
    },
    native_dispatch_gate::DispatchGate,
    native_hold::{HoldDetails, HoldReason},
    native_selection::{CaptureSelectionRequest, ExactCaptureRequest},
    protected_admission::{ProtectedAdmission, WriteSet},
};

/// Exact native evidence for a combined hold. The gate is retained metadata,
/// not a statement about destination effects or a fresh dispatch grant.
pub struct CombinedConsumptionHold {
    pub hold: HoldDetails,
    pub contract: CombinedConsumptionContract,
    pub dispatch_gate: DispatchGate,
}

impl SqliteTaskStore {
    /// Inspect an unresolved combined attempt without I/O to the destination
    /// or CAS. Inactive copies are readable; stale incarnation handles are not.
    pub fn inspect_combined_consumption_hold(
        &self,
        id: &InvocationId,
    ) -> Result<Option<CombinedConsumptionHold>> {
        require(id.is_valid())?;
        let tx = self.conn.unchecked_transaction()?;
        require_consumption_snapshot(&tx, &self.deployment)?;
        let result = read_combined_hold(&tx, id, &self.deployment.namespace)?;
        tx.commit()?;
        Ok(result)
    }
}

pub(super) fn read_combined_hold(
    conn: &Connection,
    id: &InvocationId,
    namespace: &str,
) -> Result<Option<CombinedConsumptionHold>> {
    let Some(hold) = super::hold::read_details(conn, id, namespace, false)? else {
        return Ok(None);
    };
    let Some(raw) = read_combined_plan(conn, id)? else {
        return Ok(None);
    };
    let contract = checked_combined_plan(conn, namespace, id, &raw)?;
    let gate = dispatch_gate::gate(conn, &hold.summary.attempt)?.ok_or(CommandError::Format)?;
    if !protected::gated_route(conn, id)?
        || hold.writes != *contract.writes()
        || !matches!(gate, DispatchGate::Reserved | DispatchGate::Authorized)
        || (matches!(hold.summary.reason, HoldReason::AcceptedFailure { .. })
            && gate != DispatchGate::Authorized)
    {
        return Err(CommandError::Format);
    }
    let binding = contract
        .intent()
        .binding_pin()
        .map_err(|_| CommandError::Format)?;
    protected::validate_attempt_keys(conn, &hold.summary.attempt, &binding, namespace)?;
    Ok(Some(CombinedConsumptionHold {
        hold,
        contract,
        dispatch_gate: gate,
    }))
}

const MAX_COMBINED_PLAN_BYTES: usize = 256 * 1024;

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct CombinedPlanPins {
    recipe: String,
    intent: String,
    outputs: String,
    invocation: InvocationId,
    definition: String,
    predecessors: Vec<String>,
}

impl ProtectedConsumptionHistory for SqliteTaskStore {
    type Error = CommandError;

    fn inspect_held_consumption(&self, id: &InvocationId) -> Result<Option<HeldConsumption>> {
        require(id.is_valid())?;
        let tx = self.conn.unchecked_transaction()?;
        require_consumption_snapshot(&tx, &self.deployment)?;
        let result = read_held(&tx, id, &self.deployment.namespace)?;
        tx.commit()?;
        Ok(result)
    }
}

pub(super) fn require_consumption_snapshot(
    conn: &Connection,
    deployment: &Deployment,
) -> Result<()> {
    let matching: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM deployment WHERE singleton = 1 AND namespace = ?1 AND incarnation = ?2)",
            params![deployment.namespace, deployment.incarnation], |row| row.get(0),
        )?;
    if !matching {
        return Err(Rejection::Inactive.into());
    }
    Ok(())
}

pub(super) fn read_held(
    conn: &Connection,
    id: &InvocationId,
    namespace: &str,
) -> Result<Option<HeldConsumption>> {
    use flow_model::native_hold::HoldReason;
    let Some(hold) = super::hold::read_details(conn, id, namespace, false)? else {
        return Ok(None);
    };
    if matches!(hold.summary.reason, HoldReason::AcceptedFailure { .. })
        || (protected::gated_route(conn, id)?
            && dispatch_gate::gate(conn, &hold.summary.attempt)?
                != Some(flow_model::native_dispatch_gate::DispatchGate::Authorized))
    {
        return Ok(None);
    }
    Ok(
        read_pinned_intent(conn, id, &hold.summary.attempt, namespace)?
            .map(|intent| HeldConsumption { hold, intent }),
    )
}

pub(super) fn read_pinned_intent(
    conn: &Connection,
    id: &InvocationId,
    attempt: &str,
    namespace: &str,
) -> Result<Option<ProtectedConsumptionIntent>> {
    let Some((intent, binding)) = read_intent_pins(conn, id, namespace)? else {
        return Ok(None);
    };
    super::non_start::validate_key_owner(conn, attempt, &binding, namespace)?;
    Ok(Some(intent))
}

pub(super) fn read_intent_pins(
    conn: &Connection,
    id: &InvocationId,
    namespace: &str,
) -> Result<Option<(ProtectedConsumptionIntent, String)>> {
    let Some(raw) = read_intent(conn, id)? else {
        return Ok(None);
    };
    let invocation = read_invocation(conn, id)?
        .ok_or(CommandError::Format)?
        .invocation;
    let binding = protected::read_binding(conn, id)?.ok_or(CommandError::Format)?;
    let contract = read_contract(conn, id)?.ok_or(CommandError::Format)?;
    if invocation.output_contract != contract {
        return Err(CommandError::Format);
    }
    let intent = checked_intent(&raw, namespace, &invocation.inputs, &contract, &binding)?;
    Ok(Some((intent, binding)))
}

impl ProtectedConsumptionCommands for SqliteTaskStore {
    fn plan_protected_inputs(
        &self,
        request: &CaptureSelectionRequest<'_>,
    ) -> Result<flow_model::native_selection::CaptureSelection> {
        require(request.exact_inputs.is_some())?;
        self.plan_capture_inputs(request)
    }

    fn claim_consumption(
        &mut self,
        id: &InvocationId,
        worker: &str,
        lease_ms: u32,
        admission: &ProtectedAdmission,
        intent: &ProtectedConsumptionIntent,
    ) -> Result<Option<Admission>> {
        self.claim_inner(
            id,
            worker,
            lease_ms,
            Some(admission),
            Some(&intent.canonical_json()),
            protected::ClaimRoute::Regular,
        )
    }

    fn confirm_consumption(
        &mut self,
        completion: &Completion,
        request: &CaptureSelectionRequest<'_>,
        evidence: &DestinationEvidence<'_>,
        verify: impl FnOnce(&ConsumptionConfirmation) -> std::result::Result<(), flow_model::Error>,
    ) -> Result<Receipt> {
        self.complete_consumption(completion, request, evidence, verify)
    }
}

#[cfg(target_os = "linux")]
pub use crate::artifact_verification::{InputAvailability, PendingInputAvailability};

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
        crate::artifact_verification::inspect_pending_inputs(
            selection,
            byte_limit,
            deadline,
            |reference| artifacts.observe_exact(reference, deadline),
        )
        .map_err(CommandError::Artifact)
    }

    /// Read pending inputs from one bounded capture scan and consumption snapshot.
    pub fn plan_pending_capture_inputs(
        &self,
        request: &CaptureSelectionRequest<'_>,
    ) -> Result<flow_model::native_selection::PendingCaptureSelection> {
        Ok(self.read_pending_capture_page(request, false)?.selection)
    }

    /// Read pending inputs and their recorded expiry gaps in one snapshot.
    pub fn pending_capture_page(
        &self,
        request: &CaptureSelectionRequest<'_>,
    ) -> Result<PendingCapturePage> {
        self.read_pending_capture_page(request, true)
    }

    fn read_pending_capture_page(
        &self,
        request: &CaptureSelectionRequest<'_>,
        include_gaps: bool,
    ) -> Result<PendingCapturePage> {
        let tx = self.conn.unchecked_transaction()?;
        let page = self.read_pending_capture_page_at(&tx, request, include_gaps)?;
        tx.commit()?;
        Ok(page)
    }

    pub(super) fn read_pending_capture_page_at(
        &self,
        tx: &rusqlite::Transaction<'_>,
        request: &CaptureSelectionRequest<'_>,
        include_gaps: bool,
    ) -> Result<PendingCapturePage> {
        Self::read_pending_capture_page_in(tx, &self.deployment.namespace, request, include_gaps)
    }

    pub(super) fn read_pending_capture_page_in(
        tx: &Connection,
        namespace: &str,
        request: &CaptureSelectionRequest<'_>,
        include_gaps: bool,
    ) -> Result<PendingCapturePage> {
        require(request.is_valid() && request.exact_inputs.is_none())?;
        let scope = ConsumptionScope::new(
            namespace,
            request.consumer,
            request.target,
            request.target_incarnation,
            request.generation,
        )
        .map_err(CommandError::Selection)?;
        let page = checkpoint::capture_batches(
            tx,
            namespace,
            request.source,
            request.cut,
            request.after,
            request.limit,
        )?;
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
        let selection = flow_model::native_selection::PendingCaptureSelection::from_scan(
            namespace, request, page, &confirmed,
        )
        .map_err(CommandError::Selection)?;
        let gaps = if include_gaps {
            retention_gap::read_pending(tx, &selection)?
        } else {
            Vec::new()
        };
        Ok(PendingCapturePage { selection, gaps })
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

    /// Pin protected admission and required destination confirmation together.
    /// The planner must supply canonical writes and an authorized processing
    /// generation. Use the returned declaration with `claim_protected`.
    pub fn submit_protected_consumption(
        &mut self,
        invocation: &Invocation,
        request: &CaptureSelectionRequest<'_>,
        operation: &str,
        writes: &WriteSet,
    ) -> Result<ProtectedAdmission> {
        self.submit_protected_consumption_route(invocation, request, operation, writes, false)
    }

    /// Resolve exact accepted input metadata and bind it to all required
    /// materialized output slots. Planning alone does not submit a task.
    pub fn plan_combined_consumption(
        &self,
        request: &CaptureSelectionRequest<'_>,
        operation: &str,
        outputs: &flow_model::result_bundle::MaterializedOutputContract,
        writes: &WriteSet,
    ) -> Result<CombinedConsumptionContract> {
        require(request.exact_inputs.is_some() && !outputs.is_sliced())?;
        let selection = self.plan_capture_inputs(request)?;
        CombinedConsumptionContract::for_selection(&selection, operation, outputs, writes)
            .map_err(CommandError::Selection)
    }

    /// Stage an exact combined plan for the dedicated reservation route.
    #[allow(clippy::too_many_arguments)]
    pub fn submit_planned_combined_consumption(
        &mut self,
        id: InvocationId,
        definition: String,
        predecessors: &[String],
        request: &CaptureSelectionRequest<'_>,
        operation: &str,
        outputs: &flow_model::result_bundle::MaterializedOutputContract,
        writes: &WriteSet,
    ) -> Result<()> {
        let recipe = ExactCaptureRequest::from_request(request).map_err(CommandError::Selection)?;
        let contract = self.plan_combined_consumption(request, operation, outputs, writes)?;
        let invocation = Invocation {
            id,
            definition,
            inputs: contract.intent().selection_digest().into(),
            output_contract: contract.digest(),
            loss_policy: LossPolicy::Hold,
        };
        let predecessors =
            canonical_predecessors(&invocation.id, predecessors).ok_or(Rejection::Invalid)?;
        let raw = serde_json::to_string(&CombinedPlanPins {
            recipe: recipe.canonical_json(),
            intent: contract.intent().canonical_json(),
            outputs: outputs.canonical_json(),
            invocation: invocation.id.clone(),
            definition: invocation.definition.clone(),
            predecessors: predecessors.clone(),
        })
        .map_err(|_| Rejection::Invalid)?;
        require(raw.len() <= MAX_COMBINED_PLAN_BYTES)?;
        self.submit_bound(
            &invocation,
            None,
            &predecessors,
            Some(writes),
            None,
            Some(placement::CompletionPin::Combined {
                binding: &contract
                    .intent()
                    .binding_pin()
                    .map_err(CommandError::Selection)?,
                plan: &raw,
            }),
        )
    }

    /// Reserve only an exact combined plan. A returned fence is not dispatch
    /// authority; the caller must separately acknowledge fresh authorization.
    pub fn reserve_combined_consumption(
        &mut self,
        id: &InvocationId,
        worker: &str,
        lease_ms: u32,
        request: &CaptureSelectionRequest<'_>,
        contract: &CombinedConsumptionContract,
    ) -> Result<Option<Fence>> {
        let recipe = ExactCaptureRequest::from_request(request).map_err(CommandError::Selection)?;
        self.claim_inner(
            id,
            worker,
            lease_ms,
            None,
            None,
            protected::ClaimRoute::Combined {
                recipe: &recipe.canonical_json(),
                contract,
            },
        )
        .map(|admission| admission.map(|a| a.fence))
    }

    /// Match a trusted planner's complete expected pins in one active snapshot.
    /// A missing invocation or another route is a miss, not dispatch authority.
    #[allow(clippy::too_many_arguments)]
    pub fn recover_planned_combined_consumption(
        &self,
        id: &InvocationId,
        definition: &str,
        predecessors: &[String],
        request: &CaptureSelectionRequest<'_>,
        operation: &str,
        outputs: &flow_model::result_bundle::MaterializedOutputContract,
        writes: &WriteSet,
    ) -> Result<Option<CombinedConsumptionContract>> {
        require(id.is_valid() && valid_digest(definition) && valid_key(operation))?;
        let predecessors = canonical_predecessors(id, predecessors).ok_or(Rejection::Invalid)?;
        let recipe = ExactCaptureRequest::from_request(request).map_err(CommandError::Selection)?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        let Some(raw) = read_combined_plan(&tx, id)? else {
            return Ok(None);
        };
        let (pins, contract) = checked_combined_pins(&tx, &self.deployment.namespace, id, &raw)?;
        if pins.definition != definition
            || pins.predecessors != predecessors
            || pins.recipe != recipe.canonical_json()
            || contract.intent().operation() != operation
            || pins.outputs != outputs.canonical_json()
            || contract.writes() != writes
        {
            return Err(Rejection::Conflict.into());
        }
        tx.commit()?;
        Ok(Some(contract))
    }

    /// Pin a route that requires separate dispatch authorization.
    pub fn submit_gated_consumption(
        &mut self,
        invocation: &Invocation,
        request: &CaptureSelectionRequest<'_>,
        operation: &str,
        writes: &WriteSet,
    ) -> Result<ProtectedAdmission> {
        self.submit_protected_consumption_route(invocation, request, operation, writes, true)
    }

    /// Bind a declared operation to an exact accepted selection and to native
    /// task predecessors. The planner supplies stable operation and scope
    /// identities, not independently computed input or output contract pins.
    pub fn submit_planned_gated_consumption(
        &mut self,
        id: InvocationId,
        definition: String,
        predecessors: &[String],
        request: &CaptureSelectionRequest<'_>,
        operation: &str,
        writes: &WriteSet,
    ) -> Result<ExactCaptureRequest> {
        let recipe = ExactCaptureRequest::from_request(request).map_err(CommandError::Selection)?;
        let selection = self.plan_capture_inputs(request)?;
        let intent = ProtectedConsumptionIntent::for_selection(&selection, operation)
            .map_err(CommandError::Selection)?;
        let admission = protected_admission(&selection, operation, writes.clone())
            .map_err(CommandError::Selection)?;
        let invocation = Invocation {
            id,
            definition,
            inputs: selection.digest().into(),
            output_contract: intent.contract_digest(),
            loss_policy: LossPolicy::Hold,
        };
        self.pin_protected_consumption(
            &invocation,
            predecessors,
            &admission,
            &intent,
            true,
            Some(&recipe.canonical_json()),
        )?;
        Ok(recipe)
    }

    /// Recover only an exact planned route matching deployment-owned destination
    /// configuration. This reads metadata in one snapshot and grants no authority.
    pub fn recover_planned_gated_consumption(
        &self,
        id: &InvocationId,
        operation: &str,
        scope_digest: &str,
        writes: &WriteSet,
    ) -> Result<Option<ExactCaptureRequest>> {
        let tx = self.conn.unchecked_transaction()?;
        let recipe = recover_planned_gated_recipe(
            &tx,
            &self.deployment,
            id,
            operation,
            scope_digest,
            writes,
        )?;
        tx.commit()?;
        Ok(recipe)
    }

    fn submit_protected_consumption_route(
        &mut self,
        invocation: &Invocation,
        request: &CaptureSelectionRequest<'_>,
        operation: &str,
        writes: &WriteSet,
        gated_dispatch: bool,
    ) -> Result<ProtectedAdmission> {
        require(request.exact_inputs.is_some())?;
        let selection = self.plan_capture_inputs(request)?;
        let intent = ProtectedConsumptionIntent::for_selection(&selection, operation)
            .map_err(CommandError::Selection)?;
        require(
            invocation.inputs == selection.digest()
                && invocation.output_contract == intent.contract_digest(),
        )?;
        let admission = protected_admission(&selection, operation, writes.clone())
            .map_err(CommandError::Selection)?;
        self.pin_protected_consumption(invocation, &[], &admission, &intent, gated_dispatch, None)?;
        Ok(admission)
    }

    fn pin_protected_consumption(
        &mut self,
        invocation: &Invocation,
        predecessors: &[String],
        admission: &ProtectedAdmission,
        intent: &ProtectedConsumptionIntent,
        gated_dispatch: bool,
        gated_recipe: Option<&str>,
    ) -> Result<()> {
        self.submit_bound(
            invocation,
            None,
            predecessors,
            Some(admission.writes()),
            None,
            Some(placement::CompletionPin::ProtectedConsumption {
                binding: &admission.binding_pin(),
                contract: &invocation.output_contract,
                intent: &intent.canonical_json(),
                gated_dispatch,
                gated_recipe,
            }),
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

    /// Read the original accepted receipt and confirmation through the exact
    /// scoped input link in one snapshot. This grants no dispatch authority.
    pub fn read_consumed_input_confirmation(
        &self,
        scope: &ConsumptionScope,
        materialization: &str,
    ) -> Result<Option<(Receipt, ConsumptionConfirmation)>> {
        require(scope.application_digest(materialization).is_ok())?;
        require(scope.is_in_namespace(&self.deployment.namespace))?;
        let tx = self.conn.unchecked_transaction()?;
        require_consumption_snapshot(&tx, &self.deployment)?;
        let result = lookup_input(&tx, &scope.digest(), materialization)?
            .map(|commit| {
                let result = read_confirmation(&tx, &self.deployment.namespace, scope, &commit)?;
                if !result
                    .1
                    .applied()
                    .iter()
                    .any(|input| input == materialization)
                {
                    return Err(CommandError::Format);
                }
                Ok(result)
            })
            .transpose()?;
        tx.commit()?;
        Ok(result)
    }
}

pub(super) fn recover_planned_gated_recipe(
    conn: &Connection,
    deployment: &Deployment,
    id: &InvocationId,
    operation: &str,
    scope_digest: &str,
    writes: &WriteSet,
) -> Result<Option<ExactCaptureRequest>> {
    require(id.is_valid() && valid_key(operation) && valid_digest(scope_digest))?;
    require_active(conn, deployment)?;
    let Some(raw) = read_gated_recipe(conn, id)? else {
        return Ok(None);
    };
    if super::ordered_consumption::is_ordered_recipe(&raw) {
        return Ok(None);
    }
    let (recipe, intent) = checked_gated_recipe(conn, &deployment.namespace, id, &raw)?;
    if intent.operation() != operation
        || intent.scope_digest() != scope_digest
        || writes.namespace().as_str() != deployment.namespace
        || !write_scope::matches_declaration(conn, id, Some(writes))?
    {
        return Err(Rejection::Conflict.into());
    }
    Ok(Some(recipe))
}

pub(super) fn read_contract(conn: &Connection, id: &InvocationId) -> Result<Option<String>> {
    Ok(conn.query_row(
        "SELECT consumption_contract FROM invocation WHERE (run,revision,task) = (?1,?2,?3)",
        params![id.run, id.revision, id.task],
        |row| row.get(0),
    )?)
}

pub(super) fn read_intent(conn: &Connection, id: &InvocationId) -> Result<Option<String>> {
    Ok(conn.query_row(
        "SELECT protected_consumption FROM invocation WHERE (run,revision,task) = (?1,?2,?3)",
        params![id.run, id.revision, id.task],
        |row| row.get(0),
    )?)
}

pub(super) fn read_gated_recipe(conn: &Connection, id: &InvocationId) -> Result<Option<String>> {
    Ok(conn
        .query_row(
            "SELECT gated_recipe FROM invocation WHERE (run,revision,task) = (?1,?2,?3)",
            params![id.run, id.revision, id.task],
            |row| row.get::<_, Option<String>>(0),
        )
        .optional()?
        .flatten())
}

pub(super) fn read_combined_plan(conn: &Connection, id: &InvocationId) -> Result<Option<String>> {
    Ok(conn
        .query_row(
            "SELECT combined_plan FROM invocation WHERE (run,revision,task) = (?1,?2,?3)",
            params![id.run, id.revision, id.task],
            |row| row.get(0),
        )
        .optional()?
        .flatten())
}

pub(super) fn matches_combined_recipe(raw: &str, expected: &str) -> Result<bool> {
    let pins: CombinedPlanPins = serde_json::from_str(raw).map_err(|_| CommandError::Format)?;
    Ok(pins.recipe == expected)
}

#[cfg(target_os = "linux")]
fn validate_combined_plans(conn: &Connection, namespace: &str) -> Result<()> {
    let mut stmt = conn.prepare(
        "SELECT run,revision,task,combined_plan FROM invocation WHERE combined_plan IS NOT NULL",
    )?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        let id = read_id(row)?;
        let raw: String = row.get(3)?;
        checked_combined_plan(conn, namespace, &id, &raw)?;
    }
    Ok(())
}

pub(super) fn checked_combined_plan(
    conn: &Connection,
    namespace: &str,
    id: &InvocationId,
    raw: &str,
) -> Result<CombinedConsumptionContract> {
    checked_combined_pins(conn, namespace, id, raw).map(|(_, contract)| contract)
}

fn checked_combined_pins(
    conn: &Connection,
    namespace: &str,
    id: &InvocationId,
    raw: &str,
) -> Result<(CombinedPlanPins, CombinedConsumptionContract)> {
    if raw.len() > MAX_COMBINED_PLAN_BYTES {
        return Err(CommandError::Format);
    }
    let pins: CombinedPlanPins = serde_json::from_str(raw).map_err(|_| CommandError::Format)?;
    if serde_json::to_string(&pins).ok().as_deref() != Some(raw) {
        return Err(CommandError::Format);
    }
    let CombinedPlanPins {
        recipe,
        intent,
        outputs,
        invocation: pinned_id,
        definition,
        predecessors,
    } = &pins;
    let format = |_| CommandError::Format;
    let recipe = ExactCaptureRequest::parse_retained(recipe).map_err(format)?;
    let intent = ProtectedConsumptionIntent::parse_retained(intent, namespace).map_err(format)?;
    let outputs =
        flow_model::result_bundle::MaterializedOutputContract::parse(outputs).map_err(format)?;
    if outputs.is_sliced() {
        return Err(CommandError::Format);
    }
    let writes = outputs.writes(namespace).map_err(format)?;
    let selection = checkpoint::plan_capture_inputs(conn, namespace, &recipe.as_request())
        .map_err(|error| match error {
            CommandError::Rejected(_) | CommandError::Selection(_) => CommandError::Format,
            other => other,
        })?;
    let combined = CombinedConsumptionContract::for_selection(
        &selection,
        intent.operation(),
        &outputs,
        &writes,
    )
    .map_err(format)?;
    let stored = read_invocation(conn, id)?.ok_or(CommandError::Format)?;
    if !id.is_valid()
        || pinned_id != id
        || definition != &stored.invocation.definition
        || canonical_predecessors(id, predecessors).as_ref() != Some(predecessors)
        || serde_json::to_string(predecessors).ok().as_deref() != Some(&stored.predecessors)
        || combined.intent() != &intent
        || stored.invocation.inputs != intent.selection_digest()
        || stored.invocation.output_contract != combined.digest()
        || protected::read_binding(conn, id)?.as_deref()
            != Some(&intent.binding_pin().map_err(format)?)
        || !write_scope::matches_declaration(conn, id, Some(&writes))?
    {
        return Err(CommandError::Format);
    }
    let count: i64 = conn.query_row("SELECT count(*) FROM invocation WHERE run = ?1 AND revision = ?2 AND task IN (SELECT value FROM json_each(?3))",
            params![id.run, id.revision, stored.predecessors], |row| row.get(0))?;
    if count != predecessors.len() as i64 {
        return Err(CommandError::Format);
    }
    Ok((pins, combined))
}

pub(super) fn decode_combined_bundle(
    conn: &Connection,
    namespace: &str,
    id: &InvocationId,
    plan: &str,
    bytes: &[u8],
    digest: &str,
    confirmation: &ConsumptionConfirmation,
) -> Result<flow_model::result_bundle::ResultBundle> {
    let bundle =
        flow_model::result_bundle::ResultBundle::parse(bytes).map_err(|_| CommandError::Format)?;
    let contract = checked_combined_plan(conn, namespace, id, plan)?;
    if bundle.canonical_bytes() != bytes
        || super::materialization::local_outputs(&bundle).is_none()
        || contract
            .outcome_digest(confirmation, &bundle)
            .ok()
            .as_deref()
            != Some(digest)
    {
        return Err(CommandError::Format);
    }
    Ok(bundle)
}

fn checked_gated_recipe(
    conn: &Connection,
    namespace: &str,
    id: &InvocationId,
    raw: &str,
) -> Result<(ExactCaptureRequest, ProtectedConsumptionIntent)> {
    let recipe = ExactCaptureRequest::parse_retained(raw).map_err(|_| CommandError::Format)?;
    if !id.is_valid() || !protected::gated_route(conn, id)? {
        return Err(CommandError::Format);
    }
    let (intent, _) = read_intent_pins(conn, id, namespace)?.ok_or(CommandError::Format)?;
    let selection = checkpoint::plan_capture_inputs(conn, namespace, &recipe.as_request())
        .map_err(|error| match error {
            CommandError::Rejected(_) | CommandError::Selection(_) => CommandError::Format,
            other => other,
        })?;
    if ProtectedConsumptionIntent::for_selection(&selection, intent.operation())
        .ok()
        .as_ref()
        != Some(&intent)
    {
        return Err(CommandError::Format);
    }
    Ok((recipe, intent))
}

fn checked_intent(
    raw: &str,
    namespace: &str,
    inputs: &str,
    contract: &str,
    binding: &str,
) -> Result<ProtectedConsumptionIntent> {
    let intent = ProtectedConsumptionIntent::parse_retained(raw, namespace)
        .map_err(|_| CommandError::Format)?;
    if intent.selection_digest() != inputs
        || intent.contract_digest() != contract
        || intent.binding_pin().ok().as_deref() != Some(binding)
    {
        return Err(CommandError::Format);
    }
    Ok(intent)
}

pub(super) fn still_pending(
    conn: &Connection,
    invocation: &Invocation,
    namespace: &str,
    binding: &str,
) -> Result<bool> {
    let id = &invocation.id;
    let raw = read_intent(conn, id)?;
    let contract = read_contract(conn, id)?;
    let (raw, contract) = match (raw, contract) {
        (None, None) => return Ok(true),
        (Some(raw), Some(contract)) if contract == invocation.output_contract => (raw, contract),
        _ => return Err(CommandError::Format),
    };
    let intent = checked_intent(&raw, namespace, &invocation.inputs, &contract, binding)?;
    intent_pending(conn, &intent)
}

pub(super) fn intent_pending(
    conn: &Connection,
    intent: &ProtectedConsumptionIntent,
) -> Result<bool> {
    let scope = intent.scope_digest();
    for input in intent.inputs() {
        if lookup_input(conn, &scope, input)?.is_some() {
            return Ok(false);
        }
    }
    Ok(true)
}

pub(super) fn lookup_input(conn: &Connection, scope: &str, id: &str) -> Result<Option<String>> {
    Ok(conn
        .query_row(
            "SELECT commit_id FROM consumed_input WHERE scope = ?1 AND materialization = ?2",
            params![scope, id],
            |row| row.get(0),
        )
        .optional()?)
}

/// Resolve a native receipt linked by a scoped input index in the caller's
/// snapshot. The caller must still check the exact applied input(s).
pub(super) fn read_confirmation(
    conn: &Connection,
    namespace: &str,
    scope: &ConsumptionScope,
    commit: &str,
) -> Result<(Receipt, ConsumptionConfirmation)> {
    require(valid_key(commit))?;
    let receipt = lookup(conn, namespace, commit)?.ok_or(CommandError::Format)?;
    if receipt.completion.status != OutcomeStatus::Succeeded {
        return Err(CommandError::Format);
    }
    let id = &receipt.completion.fence.invocation;
    let (raw, inputs, contract, output, combined, bundle) = conn
        .query_row(
            "SELECT a.consumption,i.inputs,i.consumption_contract,i.output_contract,
            i.combined_plan,a.bundle FROM accepted a JOIN invocation i USING (run,revision,task)
            WHERE a.commit_id = ?1 AND a.consumption IS NOT NULL AND NOT a.captured",
            [commit],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, Option<String>>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, Option<String>>(4)?,
                    r.get::<_, Option<Vec<u8>>>(5)?,
                ))
            },
        )
        .optional()?
        .ok_or(CommandError::Format)?;
    let confirmation = ConsumptionConfirmation::parse_retained(&raw, namespace)
        .map_err(|_| CommandError::Format)?;
    if confirmation.scope() != scope || confirmation.selection_digest() != inputs {
        return Err(CommandError::Format);
    }
    let outcome = &receipt.completion.outcome;
    match (combined, bundle, contract) {
        (Some(plan), Some(bytes), None) => {
            decode_combined_bundle(conn, namespace, id, &plan, &bytes, outcome, &confirmation)?;
        }
        (None, None, Some(pin))
            if pin == output
                && confirmation.contract_digest() == pin
                && confirmation.outcome_digest() == *outcome => {}
        _ => return Err(CommandError::Format),
    }
    Ok((receipt, confirmation))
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
    if let Some(binding) = protected::read_binding(conn, id)? {
        let raw = read_intent(conn, id)?.ok_or(CommandError::Format)?;
        let intent = checked_intent(
            &raw,
            &completion.fence.deployment.namespace,
            &invocation.inputs,
            &expected,
            &binding,
        )
        .map_err(|_| Rejection::Conflict)?;
        if !intent.matches_confirmation(confirmation) {
            return Err(Rejection::Conflict.into());
        }
    } else if protected_overlap(conn, confirmation)? {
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

fn protected_overlap(conn: &Connection, confirmation: &ConsumptionConfirmation) -> Result<bool> {
    let keys = serde_json::to_string(
        &confirmation
            .application_keys()
            .map_err(|_| CommandError::Format)?,
    )
    .map_err(|_| CommandError::Format)?;
    let scope = serde_json::to_string(confirmation.scope()).map_err(|_| CommandError::Format)?;
    Ok(conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM json_each(?1) j
         JOIN protected_key k ON k.kind = 'application' AND k.key = j.value
         JOIN attempt a ON a.id = k.attempt JOIN invocation i USING (run,revision,task)
         WHERE coalesce(json_extract(i.protected_consumption,'$.scope'),
             json_extract(json_extract(i.combined_plan,'$.intent'),'$.scope')) = ?2)",
        params![keys, scope],
        |row| row.get(0),
    )?)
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
pub(super) fn validate_history(
    conn: &Connection,
    namespace: &str,
    validated_ordered: bool,
) -> Result<()> {
    #[cfg(target_os = "linux")]
    validate_combined_plans(conn, namespace)?;
    let invalid: bool = conn.query_row("SELECT EXISTS (
        SELECT 1 FROM invocation WHERE consumption_contract IS NOT NULL AND consumption_contract != output_contract
        UNION ALL SELECT 1 FROM accepted a JOIN invocation i USING (run,revision,task)
            WHERE (a.consumption IS NOT NULL) != (a.succeeded = 1 AND (i.consumption_contract IS NOT NULL OR i.combined_plan IS NOT NULL))
               OR (a.consumption IS NOT NULL AND (a.bundle IS NOT NULL) != (i.combined_plan IS NOT NULL))
               OR (i.combined_plan IS NOT NULL AND (a.bundle IS NOT NULL) != a.succeeded)
        UNION ALL SELECT 1 FROM consumed_input c JOIN accepted a USING (commit_id) WHERE a.consumption IS NULL)", [], |row| row.get(0))?;
    if invalid {
        return Err(CommandError::Format);
    }
    let mut recipes = conn.prepare(
        "SELECT run, revision, task, gated_recipe FROM invocation WHERE gated_recipe IS NOT NULL",
    )?;
    let mut rows = recipes.query([])?;
    while let Some(row) = rows.next()? {
        let recipe = row.get_ref(3)?.as_str().map_err(|_| CommandError::Format)?;
        // The selective preview validator already reconstructed every ordered
        // recipe in this exact snapshot. Generic history never skips recipes.
        if validated_ordered && super::ordered_consumption::is_ordered_recipe(recipe) {
            continue;
        }
        checked_gated_recipe(conn, namespace, &read_id(row)?, recipe)?;
    }
    let mut intents = conn.prepare("SELECT protected_consumption, inputs, consumption_contract, protected_binding FROM invocation WHERE protected_consumption IS NOT NULL")?;
    let mut rows = intents.query([])?;
    while let Some(row) = rows.next()? {
        checked_intent(
            row.get_ref(0)?.as_str().map_err(|_| CommandError::Format)?,
            namespace,
            &row.get::<_, String>(1)?,
            &row.get::<_, String>(2)?,
            &row.get::<_, String>(3)?,
        )?;
    }
    let mut query = conn.prepare("SELECT a.commit_id, a.consumption, a.digest, i.inputs, i.consumption_contract,
        (SELECT count(*) FROM consumed_input c WHERE c.commit_id = a.commit_id), i.protected_binding, i.protected_consumption,
        i.combined_plan, a.bundle, i.run, i.revision, i.task
        FROM accepted a JOIN invocation i USING (run,revision,task) WHERE a.consumption IS NOT NULL")?;
    let mut rows = query.query([])?;
    while let Some(row) = rows.next()? {
        let commit: String = row.get(0)?;
        let raw: String = row.get(1)?;
        let confirmation = ConsumptionConfirmation::parse_retained(&raw, namespace)
            .map_err(|_| CommandError::Format)?;
        if confirmation.applied().len() as i64 != row.get::<_, i64>(5)?
            || row.get::<_, Option<String>>(6)?.is_some_and(|binding| {
                confirmation.protected_binding_pin().ok().as_deref() != Some(&binding)
            })
        {
            return Err(CommandError::Format);
        }
        let digest: String = row.get(2)?;
        if let Some(plan) = row.get::<_, Option<String>>(8)? {
            let id = InvocationId {
                run: row.get(10)?,
                revision: row.get(11)?,
                task: row.get(12)?,
            };
            decode_combined_bundle(
                conn,
                namespace,
                &id,
                &plan,
                &row.get::<_, Vec<u8>>(9)?,
                &digest,
                &confirmation,
            )?;
        } else {
            if confirmation.outcome_digest() != digest
                || confirmation.selection_digest() != row.get::<_, String>(3)?
                || confirmation.contract_digest() != row.get::<_, String>(4)?
            {
                return Err(CommandError::Format);
            }
            let inconsistent = match row.get::<_, Option<String>>(7)? {
                Some(raw) => !ProtectedConsumptionIntent::parse_retained(&raw, namespace)
                    .map_err(|_| CommandError::Format)?
                    .matches_confirmation(&confirmation),
                None => protected_overlap(conn, &confirmation)?,
            };
            if inconsistent {
                return Err(CommandError::Format);
            }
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
