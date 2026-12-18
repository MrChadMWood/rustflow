//! Independent projection of a fully settled installed campaign.
use super::*;
use flow_core::partition::backfill_campaign::{LOCAL_APPLY_DEFINITION, local_apply_confirmation};

#[derive(Debug, Serialize)]
pub struct SettledCampaignEvidence {
    pub stage_receipt: Receipt,
    pub stage: StagedDay,
    pub destination_receipt: Option<Receipt>,
    pub confirmation: Option<ConsumptionConfirmation>,
}

pub(in crate::native_task) fn present(conn: &Connection) -> Result<bool> {
    Ok(
        conn.query_row("SELECT EXISTS(SELECT 1 FROM daily_campaign)", [], |row| {
            row.get(0)
        })?,
    )
}

pub(in crate::native_task) fn has_stage_binding(
    conn: &Connection,
    id: &InvocationId,
) -> Result<bool> {
    Ok(fetch_binding(conn, &id.run)?.is_some_and(|(stored, _, _, _)| stored == *id))
}

pub(in crate::native_task) fn validate_history(
    conn: &Connection,
    deployment: &Deployment,
) -> Result<Vec<ArtifactRef>> {
    let original: String = conn.query_row(
        "SELECT incarnation FROM deployment_history WHERE sequence = 1",
        [],
        |row| row.get(0),
    )?;
    require(valid_key(&original) && valid_key(&deployment.incarnation))?;
    // Restrict this projection to campaign work. Other execution and artifact
    // routes need their own passive evidence and cannot ride along in this copy.
    require(conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM deployment d JOIN deployment_history h USING (incarnation)
                        JOIN write_generation g ON g.singleton = 1
                        WHERE (d.namespace,d.incarnation) = (?1,?2) AND h.sequence = ?4
                          AND (h.sequence = 1 OR (NOT d.active AND h.generation_floor = g.highwater)))
            AND (SELECT count(*) FROM deployment_history) = ?4
            AND NOT EXISTS (SELECT 1 FROM worker WHERE deployment <> ?3)
            AND NOT EXISTS (SELECT 1 FROM consumption_reconciliation WHERE authority <> ?3 OR finality_digest IS NOT NULL)
            AND NOT EXISTS (SELECT 1 FROM attempt a JOIN invocation i USING (run,revision,task)
                WHERE a.deployment <> ?3 OR a.deadline <= 0 OR a.placement_revision IS NOT NULL
                   OR a.state <> CASE WHEN a.epoch = i.epoch THEN 'accepted' ELSE 'expired' END)
            AND NOT EXISTS (SELECT 1 FROM invocation i
                WHERE i.state <> 'accepted' OR i.placement IS NOT NULL OR i.predecessors <> '[]'
                   OR i.retry_delay_ms IS NOT NULL OR i.required_outputs IS NOT NULL OR i.named_only
                   OR i.once_only OR i.combined_plan IS NOT NULL OR i.gated_recipe IS NOT NULL
                   OR i.epoch <> (SELECT count(*) FROM attempt a
                                  WHERE (a.run,a.revision,a.task) = (i.run,i.revision,i.task))
                   OR 1 <> (
                       EXISTS(SELECT 1 FROM daily_campaign_stage s WHERE (s.run,s.revision,s.task) = (i.run,i.revision,i.task))
                       + EXISTS(SELECT 1 FROM daily_campaign_apply a WHERE (a.run,a.revision,a.task) = (i.run,i.revision,i.task))))
            AND NOT EXISTS (SELECT 1 FROM daily_campaign_stage s JOIN invocation i USING (run,revision,task)
                            WHERE i.scope_count <> 0)
            AND NOT EXISTS (SELECT 1 FROM trigger_evaluation e WHERE NOT EXISTS
                            (SELECT 1 FROM daily_campaign c WHERE c.trigger_key = e.trigger_key))
            AND NOT EXISTS (SELECT 1 FROM trigger_request_intent r WHERE NOT EXISTS
                            (SELECT 1 FROM daily_campaign c WHERE c.trigger_key = r.trigger_key))
            AND NOT EXISTS (SELECT 1 FROM daily_schedule_registration)
            AND NOT EXISTS (SELECT 1 FROM daily_campaign_stage_repair)
            AND NOT EXISTS (SELECT 1 FROM daily_campaign_disposition)
            AND NOT EXISTS (SELECT 1 FROM worker_checkpoint)
            AND NOT EXISTS (SELECT 1 FROM history_batch)",
        params![deployment.namespace, deployment.incarnation, original,
                if original == deployment.incarnation { 1 } else { 2 }],
        |row| row.get::<_, bool>(0),
    )?)?;

    let mut references = Vec::new();
    let mut query = conn.prepare("SELECT trigger_key FROM daily_campaign ORDER BY trigger_key")?;
    let mut rows = query.query([])?;
    while let Some(row) = rows.next()? {
        let key: String = row.get(0)?;
        let registration = registration(conn, &key)?.ok_or(CommandError::Format)?;
        let campaign = &registration.campaign;
        let length = campaign.requested_days();
        require(
            registration.settled == length
                && registration
                    .cancellation
                    .as_ref()
                    .is_none_or(|reason| valid_key(reason))
                && retry_safe_source(campaign)
                && registration
                    .target
                    .scope
                    .is_in_namespace(&deployment.namespace)
                && registration.target.definition == blob_digest(LOCAL_APPLY_DEFINITION),
        )?;
        validate_pages(conn, campaign)?;
        let mut apply_count = 0;
        let mut previous_generation = 0;
        for index in 0..length {
            let request = campaign.stage_request(index).ok_or(CommandError::Format)?;
            let run = trigger_run_id(&deployment.namespace, &key, &request.key)
                .ok_or(CommandError::Format)?;
            let intent = trigger::dispatch::read_binding(conn, &key, &request.key)?
                .ok_or(CommandError::Format)?;
            require(
                !intent.pending
                    && intent.payload == request.payload
                    && intent.run_id == Some(run.clone()),
            )?;
            let invocation = stage_invocation(campaign, index, run);
            let stored = read_invocation(conn, &invocation.id)?.ok_or(CommandError::Format)?;
            require(stored.invocation == invocation)?;
            let (evidence, generation) =
                settled_evidence(conn, &deployment.namespace, &registration, index)?;
            require(evidence.stage_receipt.completion.fence.invocation == invocation.id)?;
            if let Some((reserved, settled)) = generation {
                require(reserved > previous_generation)?;
                previous_generation = settled;
                apply_count += 1;
            }
            if let StagedDay::Artifact { reference } = evidence.stage {
                references.push(reference);
            }
        }
        require(conn.query_row(
            "SELECT (SELECT count(*) FROM trigger_request_intent WHERE trigger_key = ?1) = ?2
                AND (SELECT count(*) FROM daily_campaign_stage WHERE trigger_key = ?1) = ?2
                AND (SELECT count(*) FROM daily_campaign_apply WHERE trigger_key = ?1) = ?3",
            params![key, length, apply_count],
            |row| row.get::<_, bool>(0),
        )?)?;
    }
    Ok(references)
}

fn validate_pages(conn: &Connection, campaign: &DailyCampaign) -> Result<()> {
    let key = campaign.trigger();
    let mut cursor = TriggerCursor::default();
    while let Some(page) = campaign
        .prepare_page(&cursor)
        .map_err(CommandError::Selection)?
    {
        require(trigger::read_evaluation(conn, key, &page.id)?.as_ref() == Some(&page))?;
        // The deterministic page comparison checks order and content; also
        // reject holes in the retained native ordinal sequence.
        require(conn.query_row(
            "SELECT max(ordinal) = ?3 FROM trigger_evaluation_request
             WHERE (trigger_key,evaluation_id) = (?1,?2)",
            params![key, page.id, page.requests.len() as i64 - 1],
            |row| row.get::<_, bool>(0),
        )?)?;
        cursor = TriggerCursor {
            revision: cursor.revision + 1,
            value: page.next_cursor,
        };
    }
    require(trigger::read_cursor(conn, key)? == cursor)
}

pub(super) fn settled_evidence(
    conn: &Connection,
    namespace: &str,
    registration: &Registration,
    index: i64,
) -> Result<(SettledCampaignEvidence, Option<(i64, i64)>)> {
    let (stage_receipt, value, materialization) =
        apply::stage_result(conn, namespace, registration, index)?.ok_or(CommandError::Format)?;
    require(stage_receipt.completion.commit == stage_commit(&stage_receipt.completion.fence))?;
    let mut evidence = SettledCampaignEvidence {
        stage_receipt,
        stage: value.clone(),
        destination_receipt: None,
        confirmation: None,
    };
    let (StagedDay::Artifact { reference }, Some(input)) = (value, materialization) else {
        require(!conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM daily_campaign_apply WHERE (trigger_key,member_index) = (?1,?2))",
            params![registration.campaign.trigger(), index],
            |row| row.get::<_, bool>(0),
        )?)?;
        return Ok((evidence, None));
    };
    let campaign = &registration.campaign;
    let plan = apply::bound_apply(
        namespace,
        registration,
        index,
        evidence.stage_receipt.clone(),
        reference,
        &input,
    )?;
    apply::require_apply_binding(conn, campaign.trigger(), index, &plan)?;
    let commit = consumption::lookup_input(conn, &plan.intent.scope_digest(), &input.id)?
        .ok_or(CommandError::Format)?;
    let (receipt, confirmation) =
        consumption::read_confirmation(conn, namespace, plan.intent.scope(), &commit)?;
    let fence = &receipt.completion.fence;
    let (reserved, resolved): (i64, Option<i64>) = conn.query_row(
        "SELECT r.generation, q.resolution_generation FROM write_reservation r
         JOIN accepted a USING (run,revision,task,epoch)
         LEFT JOIN consumption_reconciliation q ON q.commit_id = a.commit_id
         WHERE a.commit_id = ?1 AND r.released",
        [&commit],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    let commit_prefix = if resolved.is_some() {
        "campaign-resolved"
    } else {
        "campaign-apply"
    };
    let day = campaign.member(index).ok_or(CommandError::Format)?.day;
    let expected = local_apply_confirmation(
        &registration.target.destination_identity,
        day,
        &plan.intent,
        confirmation.changed_rows(),
    )
    .map_err(CommandError::Selection)?;
    require(
        fence.invocation == plan.invocation.id
            && fence.epoch == 1
            && commit == format!("{commit_prefix}:{}", fence.attempt)
            && confirmation == expected,
    )?;
    evidence.destination_receipt = Some(receipt);
    evidence.confirmation = Some(confirmation);
    Ok((evidence, Some((reserved, resolved.unwrap_or(reserved)))))
}
