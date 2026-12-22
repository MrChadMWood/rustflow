//! Ordered apply handoff over an exact ordinary stage receipt.
use super::*;

#[derive(Debug)]
pub struct CampaignApply {
    pub invocation: Invocation,
    pub stage_receipt: Receipt,
    pub artifact: ArtifactRef,
    pub intent: ProtectedConsumptionIntent,
    admission: ProtectedAdmission,
}

impl SqliteTaskStore {
    /// Explicit operator stop of an already-dispatched apply. The native
    /// cancellation route keeps the original attempt and destination hold.
    pub fn hold_daily_campaign_apply(&mut self, id: &InvocationId) -> Result<()> {
        require(
            matches!(self.schema, NativeSchema::Configured)
                && id.is_valid()
                && id.run.starts_with(APPLY_RUN_PREFIX),
        )?;
        self.write(|tx, deployment| {
            require(apply_allowed(tx, deployment, id, true)?)?;
            let stored = read_invocation(tx, id)?.ok_or(Rejection::Stale)?;
            if matches!(stored.state.as_str(), "held" | "cancel_held") {
                return Ok(());
            }
            require(
                stored.state == "claimed"
                    && cancel_in_transaction(tx, deployment, id)? == Cancellation::HeldForRecovery,
            )
        })
    }

    /// Read only the original protected declaration, even after campaign
    /// cancellation has closed fresh admission.
    pub fn reopen_daily_campaign_apply(
        &self,
        key: &str,
        index: i64,
        stage_commit: &str,
    ) -> Result<Option<CampaignApply>> {
        require(
            matches!(self.schema, NativeSchema::Configured)
                && valid_key(key)
                && valid_key(stage_commit),
        )?;
        let tx = self.conn.unchecked_transaction()?;
        let registration = registration(&tx, key)?.ok_or(Rejection::Stale)?;
        let exists: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM daily_campaign_apply WHERE trigger_key = ?1 AND member_index = ?2)",
            params![key,index], |row| row.get(0),
        )?;
        if !exists {
            return Ok(None);
        }
        let plan = apply_plan(&tx, &self.deployment.namespace, &registration, index)?
            .ok_or(CommandError::Format)?;
        require(plan.stage_receipt.completion.commit == stage_commit)?;
        require_apply_binding(&tx, key, index, &plan)?;
        tx.commit()?;
        Ok(Some(plan))
    }

    pub fn daily_campaign_stage_result(
        &self,
        key: &str,
        index: i64,
    ) -> Result<Option<(Receipt, StagedDay)>> {
        require(matches!(self.schema, NativeSchema::Configured) && valid_key(key))?;
        let tx = self.conn.unchecked_transaction()?;
        let registration = registration(&tx, key)?.ok_or(Rejection::Stale)?;
        let result = stage_result(&tx, &self.deployment.namespace, &registration, index)?
            .map(|(receipt, value, _)| (receipt, value));
        tx.commit()?;
        Ok(result)
    }

    pub fn daily_campaign_stage_failure(&self, key: &str, index: i64) -> Result<Option<Receipt>> {
        require(matches!(self.schema, NativeSchema::Configured) && valid_key(key))?;
        let tx = self.conn.unchecked_transaction()?;
        let registration = registration(&tx, key)?.ok_or(Rejection::Stale)?;
        let receipt = accepted_stage_receipt(
            &tx,
            &self.deployment.namespace,
            &registration.campaign,
            index,
        )?
        .filter(|receipt| receipt.completion.status == OutcomeStatus::Failed);
        tx.commit()?;
        Ok(receipt)
    }

    /// Bind the exact stage and destination operations. A later day cannot
    /// submit an apply, even if its fetch has already accepted.
    pub fn prepare_daily_campaign_apply(
        &mut self,
        key: &str,
        index: i64,
        stage_commit: &str,
    ) -> Result<Option<CampaignApply>> {
        require(
            matches!(self.schema, NativeSchema::Configured)
                && valid_key(key)
                && valid_key(stage_commit),
        )?;
        self.write(|tx, deployment| {
            let registration = registration(tx, key)?.ok_or(Rejection::Stale)?;
            if index != registration.settled
                || registration.cancellation.is_some()
                || !predecessor::day_proceeds(tx, &deployment.namespace, &registration, index)?
            {
                return Ok(None);
            }
            let Some(plan) = apply_plan(tx, &deployment.namespace, &registration, index)? else {
                return Ok(None);
            };
            require(plan.stage_receipt.completion.commit == stage_commit)?;
            let id = &plan.invocation.id;
            if apply_binding(tx, &id.run)?.is_none() {
                let binding = plan.admission.binding_pin();
                let intent = plan.intent.canonical_json();
                Self::prepare_campaign_apply_submission(
                    &plan.invocation,
                    plan.admission.writes(),
                    submission::CompletionPin::ProtectedConsumption {
                        binding: &binding,
                        contract: &plan.invocation.output_contract,
                        intent: &intent,
                        gated_dispatch: true,
                        gated_recipe: None,
                    },
                )?(tx, deployment)?;
                tx.execute(
                    "INSERT INTO daily_campaign_apply (trigger_key,member_index,run,revision,task)
                     VALUES (?1,?2,?3,?4,?5)",
                    params![key, index, id.run, id.revision, id.task],
                )?;
            }
            require_apply_binding(tx, key, index, &plan)?;
            Ok(Some(plan))
        })
    }

    /// Reservation is not a dispatch grant. Begin/authorize is still required.
    pub fn reserve_daily_campaign_apply(
        &mut self,
        plan: &CampaignApply,
        worker: &str,
        lease_ms: u32,
    ) -> Result<Option<Fence>> {
        require(matches!(self.schema, NativeSchema::Configured))?;
        self.claim_inner(
            &plan.invocation.id,
            worker,
            lease_ms,
            Some(&plan.admission),
            Some(&plan.intent.canonical_json()),
            protected::ClaimRoute::CampaignApply,
        )
        .map(|admitted| admitted.map(|admission| admission.fence))
    }

    /// Enter the existing gated completion transaction with destination-verified
    /// evidence of the original operation, never a fresh attempt.
    pub fn confirm_daily_campaign_apply(
        &mut self,
        fence: &Fence,
        confirmation: &ConsumptionConfirmation,
        verify: impl FnOnce(&ConsumptionConfirmation) -> bool,
    ) -> Result<Receipt> {
        require(
            matches!(self.schema, NativeSchema::Configured)
                && valid_fence(fence)
                && fence.invocation.run.starts_with(APPLY_RUN_PREFIX),
        )?;
        let completion = Completion {
            fence: fence.clone(),
            commit: format!("campaign-apply:{}", fence.attempt),
            status: OutcomeStatus::Succeeded,
            outcome: confirmation.outcome_digest(),
        };
        if lookup(&self.conn, &self.deployment.namespace, &completion.commit)?.is_none() {
            let intent = consumption::read_intent_pins(
                &self.conn,
                &fence.invocation,
                &self.deployment.namespace,
            )?
            .ok_or(Rejection::Stale)?
            .0;
            require(intent.matches_confirmation(confirmation) && verify(confirmation))?;
        }
        self.complete_evidence(&completion, None, None, Some(confirmation))
    }

    /// Advance exactly one day on its original durable evidence. A crash
    /// between task acceptance and this command leaves the same frontier
    /// eligible for replay; it never permits another destination dispatch.
    pub fn settle_daily_campaign_day(
        &mut self,
        key: &str,
        index: i64,
        stage_commit: &str,
    ) -> Result<bool> {
        require(
            matches!(self.schema, NativeSchema::Configured)
                && valid_key(key)
                && valid_key(stage_commit),
        )?;
        self.write(|tx, deployment| {
            let registration = registration(tx, key)?.ok_or(Rejection::Stale)?;
            // A disposition settles without an apply; it is not a settlement
            // of the stage. The frontier settles only a proceeding day.
            if index > registration.settled
                || !predecessor::day_proceeds(tx, &deployment.namespace, &registration, index)?
            {
                return Ok(false);
            }
            let Some((receipt, value, _)) =
                stage_result(tx, &deployment.namespace, &registration, index)?
            else {
                return Ok(false);
            };
            require(receipt.completion.commit == stage_commit)?;
            if let StagedDay::Artifact { .. } = value {
                let plan = apply_plan(tx, &deployment.namespace, &registration, index)?
                    .ok_or(CommandError::Format)?;
                let [input] = plan.intent.inputs() else {
                    return Err(CommandError::Format);
                };
                let Some(commit) =
                    consumption::lookup_input(tx, &plan.intent.scope_digest(), input)?
                else {
                    return Ok(false);
                };
                require_apply_binding(tx, key, index, &plan)?;
                let (receipt, confirmation) = consumption::read_confirmation(
                    tx,
                    &deployment.namespace,
                    plan.intent.scope(),
                    &commit,
                )?;
                require(
                    receipt.completion.fence.invocation == plan.invocation.id
                        && plan.intent.matches_confirmation(&confirmation),
                )?;
            }
            if index == registration.settled {
                tx.execute(
                    "UPDATE daily_campaign SET settled_prefix = ?2 WHERE trigger_key = ?1",
                    params![key, index + 1],
                )?;
            }
            Ok(true)
        })
    }
}

pub(super) fn stage_result(
    tx: &Connection,
    namespace: &str,
    registration: &Registration,
    index: i64,
) -> Result<Option<(Receipt, StagedDay, Option<NativeMaterialization>)>> {
    let campaign = &registration.campaign;
    let Some(receipt) = accepted_stage_receipt(tx, namespace, campaign, index)?
        .filter(|receipt| receipt.completion.status == OutcomeStatus::Succeeded)
    else {
        return Ok(None);
    };
    let commit = &receipt.completion.commit;
    let bundle =
        SqliteTaskStore::read_bundle_at(tx, namespace, commit)?.ok_or(CommandError::Format)?;
    let value = read_stage_value(&bundle)?;
    require(stage_bundle(namespace, campaign, index, &value)? == bundle)?;
    let materialization = match &value {
        StagedDay::Artifact { .. } => {
            let [single] = NativeMaterialization::from_accepted_bundle(commit, &bundle)
                .try_into()
                .map_err(|_| CommandError::Format)?;
            Some(single)
        }
        StagedDay::CompletedEmpty => None,
    };
    Ok(Some((receipt, value, materialization)))
}

/// The day's effective stage outcome: the original stage, unless it is an
/// accepted definitive failure with an accepted owner repair.
fn accepted_stage_receipt(
    tx: &Connection,
    namespace: &str,
    campaign: &DailyCampaign,
    index: i64,
) -> Result<Option<Receipt>> {
    let original = original_stage_receipt(tx, namespace, campaign, index)?;
    let Some(failed) = original
        .as_ref()
        .filter(|receipt| receipt.completion.status == OutcomeStatus::Failed)
    else {
        return Ok(original);
    };
    let Some(binding) = repair::member_repair(tx, campaign.trigger(), index)? else {
        return Ok(original);
    };
    repair::verified_repair(tx, campaign, &binding)?;
    require(binding.authorization.failed_stage_commit == failed.completion.commit)?;
    let Some(commit) = &binding.stage_commit else {
        return Ok(original);
    };
    let receipt = lookup(tx, namespace, commit)?.ok_or(CommandError::Format)?;
    require(
        receipt.completion.fence.invocation == binding.id
            && receipt.completion.status == OutcomeStatus::Succeeded,
    )?;
    Ok(Some(receipt))
}

/// The receipt of the member's original stage fetch, never a repair.
pub(super) fn original_stage_receipt(
    tx: &Connection,
    namespace: &str,
    campaign: &DailyCampaign,
    index: i64,
) -> Result<Option<Receipt>> {
    let record = tx
        .query_row(
            "SELECT run,revision,task,stage_commit FROM daily_campaign_stage
         WHERE trigger_key = ?1 AND member_index = ?2",
            params![campaign.trigger(), index],
            |row| Ok((read_id(row)?, row.get::<_, Option<String>>(3)?)),
        )
        .optional()?;
    let Some((id, Some(commit))) = record else {
        return Ok(None);
    };
    require(campaign.member(index).is_some())?;
    let receipt = lookup(tx, namespace, &commit)?.ok_or(CommandError::Format)?;
    require(
        receipt.completion.fence.invocation == id
            && stage_invocation(campaign, index, id.run.clone()).id == id,
    )?;
    Ok(Some(receipt))
}

fn apply_plan(
    tx: &Connection,
    namespace: &str,
    registration: &Registration,
    index: i64,
) -> Result<Option<CampaignApply>> {
    let Some((stage_receipt, StagedDay::Artifact { reference }, Some(input))) =
        stage_result(tx, namespace, registration, index)?
    else {
        return Ok(None);
    };
    bound_apply(
        namespace,
        registration,
        index,
        stage_receipt,
        reference,
        &input,
    )
    .map(Some)
}

pub(super) fn bound_apply(
    namespace: &str,
    registration: &Registration,
    index: i64,
    stage_receipt: Receipt,
    reference: ArtifactRef,
    input: &NativeMaterialization,
) -> Result<CampaignApply> {
    let campaign = &registration.campaign;
    let day = campaign.member(index).ok_or(CommandError::Format)?.day;
    let target = &registration.target;
    let scope = target.scope.digest();
    let operation =
        blob_digest(format!("rustflow/daily-campaign-operation/v1\0{scope}\0{day}").as_bytes());
    let selection = blob_digest(
        &serde_json::to_vec(&(
            "rustflow/daily-campaign-selection/v1",
            campaign.pin(),
            day,
            &stage_receipt,
            reference
                .canonical_bytes()
                .map_err(CommandError::Selection)?,
        ))
        .map_err(|_| CommandError::Format)?,
    );
    let intent = ProtectedConsumptionIntent::for_staged_materialization(
        &target.scope,
        &operation,
        &selection,
        &input.id,
    )
    .map_err(CommandError::Selection)?;
    let invocation = Invocation {
        id: InvocationId {
            run: format!("{APPLY_RUN_PREFIX}{operation}"),
            revision: intent.contract_digest(),
            task: "apply".into(),
        },
        definition: target.definition.clone(),
        inputs: selection,
        output_contract: intent.contract_digest(),
        loss_policy: LossPolicy::Hold,
    };
    let admission = intent
        .admission(target.writes(namespace)?)
        .map_err(CommandError::Selection)?;
    Ok(CampaignApply {
        invocation,
        stage_receipt,
        artifact: reference,
        intent,
        admission,
    })
}

fn apply_binding(tx: &Connection, run: &str) -> Result<Option<(InvocationId, String, i64)>> {
    Ok(tx.query_row(
        "SELECT run,revision,task,trigger_key,member_index FROM daily_campaign_apply WHERE run = ?1",
        [run], |row| Ok((read_id(row)?,row.get(3)?,row.get(4)?)),
    ).optional()?)
}

pub(super) fn require_apply_binding(
    tx: &Connection,
    key: &str,
    index: i64,
    plan: &CampaignApply,
) -> Result<()> {
    let id = &plan.invocation.id;
    let stored = read_invocation(tx, id)?.ok_or(CommandError::Format)?;
    require(
        apply_binding(tx, &id.run)?.as_ref() == Some(&(id.clone(), key.into(), index))
            && stored.invocation == plan.invocation
            && consumption::read_intent(tx, id)?.as_deref()
                == Some(plan.intent.canonical_json().as_str())
            && protected::read_binding(tx, id)?.as_deref()
                == Some(plan.admission.binding_pin().as_str())
            && protected::gated_route(tx, id)?
            && write_scope::matches_declaration(tx, id, Some(plan.admission.writes()))?,
    )
}

/// Called under the claim, dispatch-gate or reconciliation transaction.
pub(in crate::native_task) fn apply_allowed(
    tx: &Connection,
    deployment: &Deployment,
    id: &InvocationId,
    settle_only: bool,
) -> Result<bool> {
    let Some((stored, key, index)) = apply_binding(tx, &id.run)? else {
        return Ok(false);
    };
    let registration = registration(tx, &key)?.ok_or(CommandError::Format)?;
    if id != &stored
        || (!settle_only
            && (registration.cancellation.is_some()
                || index != registration.settled
                || !predecessor::day_proceeds(tx, &deployment.namespace, &registration, index)?))
    {
        return Ok(false);
    }
    let plan =
        apply_plan(tx, &deployment.namespace, &registration, index)?.ok_or(CommandError::Format)?;
    require_apply_binding(tx, &key, index, &plan)?;
    Ok(true)
}
