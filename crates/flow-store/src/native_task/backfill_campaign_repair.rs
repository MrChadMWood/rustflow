//! Explicit owner repair of one definitively failed campaign stage.
//!
//! The original failed stage, its fenced attempt and accepted failure stay
//! unchanged. A repair is a separate retry-safe fetch whose invocation pins the
//! exact failed commit and the authorized replacement bytes. Its accepted
//! success becomes the day's effective stage only through this record, so the
//! ordinary ordered apply re-evaluates the day on resume.
use super::*;

pub(in crate::native_task) const REPAIR_RUN_PREFIX: &str = "daily-backfill-repair-v1:";
const MAX_AUTHORIZATION_BYTES: usize = 4096;

/// Owner authorization for one replacement of a failed day. `replacement`
/// is the `sha256:` digest of the exact corrected day bytes; an empty
/// replacement is exactly the two bytes `[]`.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CampaignStageRepair {
    pub failed_stage_commit: String,
    pub replacement: String,
    pub actor: String,
    pub reason: String,
}

impl CampaignStageRepair {
    fn canonical(&self) -> Result<Vec<u8>> {
        require(
            valid_key(&self.failed_stage_commit)
                && valid_digest(&self.replacement)
                && valid_key(&self.actor)
                && valid_key(&self.reason),
        )?;
        let bytes = serde_json::to_vec(self).map_err(|_| CommandError::Format)?;
        require(bytes.len() <= MAX_AUTHORIZATION_BYTES)?;
        Ok(bytes)
    }

    fn digest(&self, campaign: &DailyCampaign, index: i64) -> Result<String> {
        let pin: String = campaign.pin().iter().map(|b| format!("{b:02x}")).collect();
        let day = campaign.member(index).ok_or(Rejection::Invalid)?.day;
        Ok(blob_digest(
            &serde_json::to_vec(&(
                "rustflow/daily-campaign-stage-repair/v1",
                campaign.trigger(),
                pin,
                index,
                day,
                self,
            ))
            .map_err(|_| CommandError::Format)?,
        ))
    }

    /// The accepted repair value must be exactly the authorized bytes.
    pub(super) fn admits(&self, value: &StagedDay) -> bool {
        match value {
            StagedDay::Artifact { reference } => reference.blob_digest() == self.replacement,
            StagedDay::CompletedEmpty => self.replacement == blob_digest(b"[]"),
        }
    }
}

/// Retained repair facts for inspection. The original failed commit stays
/// the member's `stage_commit`.
#[derive(Debug, Clone, Eq, PartialEq, Serialize)]
pub struct CampaignRepairProgress {
    pub authorization: CampaignStageRepair,
    pub state: String,
    pub stage_commit: Option<String>,
}

pub(super) struct RepairBinding {
    pub id: InvocationId,
    pub key: String,
    pub index: i64,
    pub authorization: CampaignStageRepair,
    pub stage_commit: Option<String>,
}

pub(super) fn repair_binding(conn: &Connection, run: &str) -> Result<Option<RepairBinding>> {
    read_repair(
        conn,
        "SELECT run,revision,task,trigger_key,member_index,authorization,stage_commit
         FROM daily_campaign_stage_repair WHERE run = ?1",
        params![run],
    )
}

pub(super) fn member_repair(
    conn: &Connection,
    key: &str,
    index: i64,
) -> Result<Option<RepairBinding>> {
    read_repair(
        conn,
        "SELECT run,revision,task,trigger_key,member_index,authorization,stage_commit
         FROM daily_campaign_stage_repair WHERE (trigger_key,member_index) = (?1,?2)",
        params![key, index],
    )
}

fn read_repair(
    conn: &Connection,
    sql: &str,
    params: impl rusqlite::Params,
) -> Result<Option<RepairBinding>> {
    let row = conn
        .query_row(sql, params, |row| {
            Ok((
                read_id(row)?,
                row.get::<_, String>(3)?,
                row.get::<_, i64>(4)?,
                row.get::<_, Vec<u8>>(5)?,
                row.get::<_, Option<String>>(6)?,
            ))
        })
        .optional()?;
    row.map(|(id, key, index, bytes, stage_commit)| {
        let authorization: CampaignStageRepair =
            serde_json::from_slice(&bytes).map_err(|_| CommandError::Format)?;
        require(authorization.canonical()? == bytes)?;
        Ok(RepairBinding {
            id,
            key,
            index,
            authorization,
            stage_commit,
        })
    })
    .transpose()
}

pub(super) fn repair_invocation(
    campaign: &DailyCampaign,
    index: i64,
    authorization: &CampaignStageRepair,
) -> Result<Invocation> {
    let producer = &campaign.spec().producer;
    let digest = authorization.digest(campaign, index)?;
    Ok(Invocation {
        id: InvocationId {
            run: format!("{REPAIR_RUN_PREFIX}{digest}"),
            revision: digest.clone(),
            task: producer.task.clone(),
        },
        definition: producer.definition.clone(),
        inputs: digest,
        output_contract: producer.output_contract.clone(),
        loss_policy: LossPolicy::RetrySafe,
    })
}

/// The repair's exact stored invocation, checked against its authorization.
pub(super) fn verified_repair(
    conn: &Connection,
    campaign: &DailyCampaign,
    binding: &RepairBinding,
) -> Result<Invocation> {
    let expected = repair_invocation(campaign, binding.index, &binding.authorization)?;
    let stored = read_invocation(conn, &binding.id)?.ok_or(CommandError::Format)?;
    require(
        expected.id == binding.id
            && stored.invocation == expected
            && retry_safe_source(campaign)
            && campaign.trigger() == binding.key,
    )?;
    Ok(expected)
}

impl SqliteTaskStore {
    /// Owner command: allocate the one repair fetch for an exact accepted
    /// failed stage. Exact replay returns the original repair invocation;
    /// a different authorization for the same day conflicts. `None` means the
    /// active fetch limit is full; retry after another fetch settles.
    pub fn issue_daily_campaign_stage_repair(
        &mut self,
        key: &str,
        index: i64,
        authorization: &CampaignStageRepair,
    ) -> Result<Option<Invocation>> {
        require(matches!(self.schema, NativeSchema::Configured) && valid_key(key))?;
        let bytes = authorization.canonical()?;
        self.write(|tx, deployment| {
            let registration = registration(tx, key)?.ok_or(Rejection::Stale)?;
            let campaign = &registration.campaign;
            require(retry_safe_source(campaign))?;
            let invocation = repair_invocation(campaign, index, authorization)?;
            if let Some(existing) = member_repair(tx, key, index)? {
                require(existing.authorization == *authorization)?;
                verified_repair(tx, campaign, &existing)?;
                return Ok(Some(invocation));
            }
            let failed = apply::original_stage_receipt(tx, &deployment.namespace, campaign, index)?
                .ok_or(Rejection::Invalid)?;
            require(
                failed.completion.status == OutcomeStatus::Failed
                    && failed.completion.commit == authorization.failed_stage_commit
                    && index >= registration.settled
                    && registration.cancellation.is_none(),
            )?;
            if active_fetches(tx, key)? >= i64::from(campaign.spec().admission.max_active_fetches) {
                return Ok(None);
            }
            Self::prepare_campaign_repair_submission(&invocation)?(tx, deployment)?;
            tx.execute(
                "INSERT INTO daily_campaign_stage_repair
                 (trigger_key,member_index,failed_commit,authorization,run,revision,task)
                 VALUES (?1,?2,?3,?4,?5,?6,?7)",
                params![
                    key,
                    index,
                    authorization.failed_stage_commit,
                    bytes,
                    invocation.id.run,
                    invocation.id.revision,
                    invocation.id.task
                ],
            )?;
            Ok(Some(invocation))
        })
    }

    /// The original failed receipt and the retained repair, if any.
    pub fn daily_campaign_stage_repair(
        &self,
        key: &str,
        index: i64,
    ) -> Result<Option<(Receipt, CampaignStageRepair, Option<Receipt>)>> {
        require(matches!(self.schema, NativeSchema::Configured) && valid_key(key))?;
        let tx = self.conn.unchecked_transaction()?;
        let registration = registration(&tx, key)?.ok_or(Rejection::Stale)?;
        let Some(repair) = member_repair(&tx, key, index)? else {
            return Ok(None);
        };
        verified_repair(&tx, &registration.campaign, &repair)?;
        let failed = apply::original_stage_receipt(
            &tx,
            &self.deployment.namespace,
            &registration.campaign,
            index,
        )?
        .ok_or(CommandError::Format)?;
        require(
            failed.completion.status == OutcomeStatus::Failed
                && failed.completion.commit == repair.authorization.failed_stage_commit,
        )?;
        let accepted = repair
            .stage_commit
            .as_ref()
            .map(|commit| {
                let receipt =
                    lookup(&tx, &self.deployment.namespace, commit)?.ok_or(CommandError::Format)?;
                require(receipt.completion.fence.invocation == repair.id)?;
                Ok::<_, CommandError>(receipt)
            })
            .transpose()?;
        tx.commit()?;
        Ok(Some((failed, repair.authorization, accepted)))
    }
}
