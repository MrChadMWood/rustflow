//! Native SQLite admission for fixed UTC backfill campaigns.
use super::{trigger, *};
use crate::native_artifacts::LocalArtifacts;
use flow_core::partition::backfill_campaign::{
    DailyCampaign, DailyCampaignSpec, LOCAL_STAGE_DEFINITION, LOCAL_STAGE_OUTPUT,
    MAX_DECLARATION_BYTES, Member,
};
use flow_model::{
    artifact_ref::ArtifactRef,
    identity::blob_digest,
    native_consumption::{ConsumptionConfirmation, ConsumptionScope, ProtectedConsumptionIntent},
    native_task::trigger_run_id,
    native_trigger::TriggerCursor,
    protected_admission::{ProtectedAdmission, StableKey, WriteScope, WriteSet},
    result_bundle::{
        Coverage, NativeMaterialization, OutputEvidence, ProposedOutcome, ResultBundle,
    },
};
use serde::{Deserialize, Serialize};
use std::time::Instant;

#[path = "backfill_campaign_apply.rs"]
mod apply;
#[path = "backfill_campaign_history.rs"]
pub(super) mod history;
#[path = "backfill_campaign_predecessor.rs"]
mod predecessor;
#[path = "backfill_campaign_repair.rs"]
mod repair;
pub use apply::CampaignApply;
pub(super) use apply::apply_allowed;
pub use history::SettledCampaignEvidence;
pub use predecessor::{
    CampaignDayDisposition, CampaignDayGate, DayOutcome, PredecessorBasis, UnsatisfiedPredecessor,
};
pub(super) use repair::REPAIR_RUN_PREFIX;
pub use repair::{CampaignRepairProgress, CampaignStageRepair};
pub(super) const APPLY_RUN_PREFIX: &str = "daily-backfill-apply-v1:";
const INVALID_PINNED_ROWS: &[u8] = b"rustflow/daily-campaign-invalid-pinned-rows/v1";

#[derive(Debug, Serialize)]
pub struct CampaignPosition {
    pub requested: i64,
    pub queued_through: i64,
    pub settled_through: i64,
    pub stage_capacity: u32,
    pub active_fetch_reservations: i64,
    pub cancel_reason: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct CampaignMemberProgress {
    pub index: i64,
    pub day: i64,
    pub queued: bool,
    pub settled: bool,
    pub stage_state: Option<String>,
    pub stage_commit: Option<String>,
    pub stage_succeeded: Option<bool>,
    pub apply_state: Option<String>,
    pub apply_commit: Option<String>,
    /// An explicit owner repair of this member's failed stage. The failed
    /// `stage_commit` above is retained unchanged.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub repair: Option<CampaignRepairProgress>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub settled_evidence: Option<SettledCampaignEvidence>,
    /// The day settled without an apply under the declared predecessor policy.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub disposition: Option<CampaignDayDisposition>,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize)]
#[serde(tag = "coverage", rename_all = "snake_case")]
pub enum StagedDay {
    Artifact {
        #[serde(serialize_with = "serialize_stage_artifact")]
        reference: ArtifactRef,
    },
    CompletedEmpty,
}

fn serialize_stage_artifact<S: serde::Serializer>(
    reference: &ArtifactRef,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    reference.to_value().serialize(serializer)
}

/// Explicit owner declaration for one destination resource. The destination
/// operation identity is derived from its scope and the civil day.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CampaignApplyTarget {
    pub scope: ConsumptionScope,
    pub definition: String,
    pub destination_identity: String,
}

impl CampaignApplyTarget {
    pub fn pin(&self) -> Result<String> {
        require(
            self.scope.is_valid()
                && valid_digest(&self.definition)
                && valid_digest(&self.destination_identity),
        )?;
        Ok(blob_digest(
            &serde_json::to_vec(&("rustflow/daily-campaign-apply/v1", self))
                .map_err(|_| CommandError::Format)?,
        ))
    }

    fn writes(&self, namespace: &str) -> Result<WriteSet> {
        require(self.scope.is_in_namespace(namespace))?;
        let namespace = StableKey::new(namespace).map_err(CommandError::Selection)?;
        let target = StableKey::new(self.scope.target()).map_err(CommandError::Selection)?;
        WriteSet::new(namespace, &[WriteScope::Resource(target)]).map_err(CommandError::Selection)
    }
}

struct Registration {
    campaign: DailyCampaign,
    target: CampaignApplyTarget,
    settled: i64,
    cancellation: Option<String>,
}

impl SqliteTaskStore {
    /// Preflight the operator path before opening source or destination data.
    /// Native write transactions still check authority at admission.
    pub fn require_daily_campaign_writer(&self) -> Result<()> {
        require(matches!(self.schema, NativeSchema::Configured))?;
        require_active(&self.conn, &self.deployment)
    }

    /// Owner command: retain the complete declaration without expanding it.
    pub fn register_daily_campaign(
        &mut self,
        campaign: &DailyCampaign,
        target: &CampaignApplyTarget,
    ) -> Result<()> {
        require(
            matches!(self.schema, NativeSchema::Configured)
                && (1..=MAX_DECLARATION_BYTES).contains(&campaign.canonical_bytes().len())
                && target.pin()? == campaign.spec().apply_scope
                && target.scope.is_in_namespace(&self.deployment.namespace)
                && retry_safe_source(campaign),
        )?;
        let target_bytes = serde_json::to_vec(target).map_err(|_| CommandError::Format)?;
        self.write(|tx, deployment| {
            trigger::catalog::require_schedule_store(tx, deployment)?;
            let key = campaign.trigger();
            if let Some(registration) = registration(tx, key)? {
                return require(registration.campaign.pin() == campaign.pin());
            }
            require(trigger::read_cursor(tx, key)? == TriggerCursor::default())?;
            let inserted = tx.execute(
                "INSERT INTO daily_campaign (trigger_key, declaration, pin, apply_scope, apply_target)
                 VALUES (?1,?2,?3,?4,?5) ON CONFLICT(apply_scope) DO NOTHING",
                params![
                    key,
                    campaign.canonical_bytes(),
                    campaign.pin().as_slice(),
                    target.scope.digest(),
                    target_bytes
                ],
            )?;
            require(inserted == 1)
        })
    }

    /// Accept one exact page at the retained index frontier. Exact replay
    /// returns its original cursor; a speculative page cannot grow the queue.
    pub fn queue_daily_campaign_page(
        &mut self,
        key: &str,
        original: &TriggerCursor,
    ) -> Result<Option<TriggerCursor>> {
        require(matches!(self.schema, NativeSchema::Configured) && valid_key(key))?;
        self.write(|tx, deployment| {
            let registration = registration(tx, key)?.ok_or(Rejection::Stale)?;
            let campaign = registration.campaign;
            let Some(page) = campaign
                .prepare_page(original)
                .map_err(CommandError::Selection)?
            else {
                return Ok(None);
            };
            if trigger::read_evaluation(tx, key, &page.id)?.is_none() {
                require(registration.cancellation.is_none())?;
                let requested = campaign
                    .requested_prefix(original)
                    .map_err(CommandError::Selection)?;
                // A page becomes useful as soon as the stage window reaches
                // it. Only one page can extend beyond that window.
                require(requested < registration.settled + i64::from(campaign.stage_capacity()))?;
            }
            trigger::accept_campaign_page(tx, deployment, original, &page).map(Some)
        })
    }

    /// One coherent read: the range is immutable, the frontiers are current.
    pub fn inspect_daily_campaign(&self, key: &str) -> Result<(DailyCampaign, CampaignPosition)> {
        require(matches!(self.schema, NativeSchema::Configured) && valid_key(key))?;
        let tx = self.conn.unchecked_transaction()?;
        let result = position(&tx, key)?;
        tx.commit()?;
        Ok(result)
    }

    /// Seek one bounded page of the immutable member range, joining just
    /// that page's actual attempts and receipts from the same read snapshot.
    pub fn inspect_daily_campaign_members(
        &self,
        key: &str,
        start: i64,
    ) -> Result<(
        DailyCampaign,
        CampaignPosition,
        Vec<CampaignMemberProgress>,
        Option<i64>,
    )> {
        require(matches!(self.schema, NativeSchema::Configured) && valid_key(key))?;
        let tx = self.conn.unchecked_transaction()?;
        let (campaign, position) = position(&tx, key)?;
        let active: bool = tx.query_row(
            "SELECT active FROM deployment WHERE singleton = 1",
            [],
            |row| row.get(0),
        )?;
        let current = registration(&tx, key)?.ok_or(CommandError::Format)?;
        let inactive_registration = (!active).then_some(&current);
        require((0..=position.requested).contains(&start))?;
        let end = (start + i64::from(campaign.spec().admission.request_page_days))
            .min(position.requested);
        let members = {
            let mut query = tx.prepare(
                "SELECT s.member_index, si.state, s.stage_commit, cs.succeeded, ai.state, ca.commit_id
                 FROM daily_campaign_stage s
                 JOIN invocation si ON (si.run,si.revision,si.task) = (s.run,s.revision,s.task)
                 LEFT JOIN accepted cs ON cs.commit_id = s.stage_commit
                 LEFT JOIN daily_campaign_apply a USING(trigger_key,member_index)
                 LEFT JOIN invocation ai ON (ai.run,ai.revision,ai.task) = (a.run,a.revision,a.task)
                 LEFT JOIN accepted ca ON (ca.run,ca.revision,ca.task) = (a.run,a.revision,a.task)
                 WHERE s.trigger_key = ?1 AND s.member_index >= ?2 AND s.member_index < ?3
                 ORDER BY s.member_index",
            )?;
            let mut retained = query.query(params![key, start, end])?;
            let mut next = retained.next()?;
            let mut members = Vec::with_capacity((end - start) as usize);
            for index in start..end {
                let mut member = CampaignMemberProgress {
                    index,
                    day: campaign.member(index).ok_or(CommandError::Format)?.day,
                    queued: index < position.queued_through,
                    settled: index < position.settled_through,
                    stage_state: None,
                    stage_commit: None,
                    stage_succeeded: None,
                    apply_state: None,
                    apply_commit: None,
                    repair: None,
                    settled_evidence: None,
                    disposition: None,
                };
                if let Some(row) = next
                    && row.get::<_, i64>(0)? == index
                {
                    member.stage_state = Some(row.get(1)?);
                    member.stage_commit = row.get(2)?;
                    member.stage_succeeded = row.get(3)?;
                    member.apply_state = row.get(4)?;
                    member.apply_commit = row.get(5)?;
                    next = retained.next()?;
                }
                if member.stage_succeeded == Some(false)
                    && let Some(binding) = repair::member_repair(&tx, key, index)?
                {
                    repair::verified_repair(&tx, &campaign, &binding)?;
                    member.repair = Some(CampaignRepairProgress {
                        state: read_invocation(&tx, &binding.id)?
                            .ok_or(CommandError::Format)?
                            .state,
                        authorization: binding.authorization,
                        stage_commit: binding.stage_commit,
                    });
                }
                member.disposition = predecessor::verified_disposition(
                    &tx,
                    &self.deployment.namespace,
                    &current,
                    index,
                )?;
                if member.settled
                    && member.disposition.is_none()
                    && let Some(registration) = inactive_registration
                {
                    member.settled_evidence = Some(
                        history::settled_evidence(
                            &tx,
                            &self.deployment.namespace,
                            registration,
                            index,
                        )?
                        .0,
                    );
                }
                members.push(member);
            }
            members
        };
        tx.commit()?;
        let next = (end < position.requested).then_some(end);
        Ok((campaign, position, members, next))
    }

    /// Allocate one durable fetch reservation and one native logical run.
    /// The reservation counts against the limit until the task accepts.
    /// No worker fence is granted here.
    pub fn issue_daily_campaign_stage(
        &mut self,
        key: &str,
        index: i64,
    ) -> Result<Option<Invocation>> {
        require(matches!(self.schema, NativeSchema::Configured) && valid_key(key))?;
        self.write(|tx, deployment| {
            let registration = registration(tx, key)?.ok_or(Rejection::Stale)?;
            let campaign = registration.campaign;
            let request = campaign.stage_request(index).ok_or(Rejection::Invalid)?;
            let id = trigger_run_id(&deployment.namespace, key, &request.key)
                .ok_or(CommandError::Format)?;
            let invocation = stage_invocation(&campaign, index, id);
            if let Some((stored, _, _)) = stage_binding(tx, &invocation.id.run)? {
                require(stored == invocation.id)?;
                let retained = read_invocation(tx, &stored)?.ok_or(CommandError::Format)?;
                require(retained.invocation == invocation)?;
                return Ok(Some(invocation));
            }
            if registration.cancellation.is_some()
                || active_fetches(tx, key)?
                    >= i64::from(campaign.spec().admission.max_active_fetches)
                || !campaign
                    .stage_window(registration.settled, &trigger::read_cursor(tx, key)?)
                    .map_err(CommandError::Selection)?
                    .contains(&index)
            {
                return Ok(None);
            }
            let intent =
                trigger::dispatch::read_binding(tx, key, &request.key)?.ok_or(Rejection::Stale)?;
            require(
                intent.pending && intent.run_id.is_none() && intent.payload == request.payload,
            )?;
            trigger::dispatch::insert_run(tx, &invocation.id.run, key, &request.key)?;
            Self::prepare_campaign_stage_submission(&invocation)?(tx, deployment)?;
            tx.execute(
                "INSERT INTO daily_campaign_stage (trigger_key,member_index,run,revision,task)
                 VALUES (?1,?2,?3,?4,?5)",
                params![
                    key,
                    index,
                    invocation.id.run,
                    invocation.id.revision,
                    invocation.id.task
                ],
            )?;
            require(trigger::dispatch::mark_delivered(tx, key, &request.key)? == 1)?;
            Ok(Some(invocation))
        })
    }

    pub fn claim_daily_campaign_stage(
        &mut self,
        id: &InvocationId,
        worker: &str,
        lease_ms: u32,
    ) -> Result<Option<Admission>> {
        require(matches!(self.schema, NativeSchema::Configured))?;
        self.claim_inner(
            id,
            worker,
            lease_ms,
            None,
            None,
            protected::ClaimRoute::CampaignStage,
        )
    }

    /// The trusted read-only worker has stopped using this attempt, without
    /// sending an acceptance command. Return its fence, not its day reservation.
    pub fn abandon_daily_campaign_fetch(&mut self, fence: &Fence) -> Result<()> {
        require(matches!(self.schema, NativeSchema::Configured) && valid_fence(fence))?;
        self.write(|tx, deployment| {
            let (id, key, index, repair) =
                fetch_binding(tx, &fence.invocation.run)?.ok_or(Rejection::Stale)?;
            let campaign = registration(tx, &key)?
                .ok_or(CommandError::Format)?
                .campaign;
            let expected = match &repair {
                Some(binding) => repair::verified_repair(tx, &campaign, binding)?,
                None => stage_invocation(&campaign, index, id.run.clone()),
            };
            require(
                id == fence.invocation
                    && expected.loss_policy == LossPolicy::RetrySafe
                    && read_invocation(tx, &id)?
                        .is_some_and(|stored| stored.invocation == expected),
            )?;
            active_deadline(tx, deployment, fence, now(tx)?)?;
            retire_lost_attempt(tx, &id, fence.epoch, LossPolicy::RetrySafe)?;
            Ok(())
        })
    }

    /// Only a definitive format failure of authenticated immutable bytes is a
    /// terminal stage outcome. A missing or crossed source is not this outcome.
    pub fn reject_daily_campaign_stage_rows(&mut self, fence: &Fence) -> Result<Receipt> {
        require(matches!(self.schema, NativeSchema::Configured) && valid_fence(fence))?;
        let (id, key, _) =
            stage_binding(&self.conn, &fence.invocation.run)?.ok_or(Rejection::Stale)?;
        let campaign = registration(&self.conn, &key)?
            .ok_or(CommandError::Format)?
            .campaign;
        require(id == fence.invocation && retry_safe_source(&campaign))?;
        self.complete(&Completion {
            fence: fence.clone(),
            commit: stage_commit(fence),
            status: OutcomeStatus::Failed,
            outcome: blob_digest(INVALID_PINNED_ROWS),
        })
    }

    /// Submit an explicit typed stage result through the ordinary acceptance
    /// transaction. A retained exact replay needs no live source or CAS read.
    pub fn complete_daily_campaign_stage(
        &mut self,
        fence: &Fence,
        stage: &StagedDay,
        artifacts: &LocalArtifacts,
        deadline: Instant,
    ) -> Result<Receipt> {
        require(matches!(self.schema, NativeSchema::Configured) && valid_fence(fence))?;
        let (id, key, index, repair) =
            fetch_binding(&self.conn, &fence.invocation.run)?.ok_or(Rejection::Stale)?;
        require(id == fence.invocation)?;
        let campaign = registration(&self.conn, &key)?
            .ok_or(CommandError::Format)?
            .campaign;
        if let Some(binding) = &repair {
            require(binding.authorization.admits(stage))?;
        }
        let proposal = stage_bundle(&self.deployment.namespace, &campaign, index, stage)?;
        let completion = Completion {
            fence: fence.clone(),
            commit: stage_commit(fence),
            status: OutcomeStatus::Succeeded,
            outcome: proposal.outcome_digest(),
        };
        if let StagedDay::Artifact { reference } = stage
            && lookup(&self.conn, &self.deployment.namespace, &completion.commit)?.is_none()
        {
            artifacts
                .verify_durable(
                    reference,
                    campaign.spec().admission.max_stage_bytes_per_day,
                    deadline,
                )
                .map_err(CommandError::Artifact)?;
        }
        self.complete_with(&completion, Some(&proposal), None, None, true, None, None)
    }

    /// Stop fresh page, stage and apply admission in one write. Reservations
    /// already granted remain fenced and eligible for exact readback.
    pub fn cancel_daily_campaign(&mut self, key: &str, reason: &str) -> Result<()> {
        require(
            matches!(self.schema, NativeSchema::Configured) && valid_key(key) && valid_key(reason),
        )?;
        self.write(|tx, _| {
            let registration = registration(tx, key)?.ok_or(Rejection::Stale)?;
            if let Some(existing) = registration.cancellation {
                return require(existing == reason);
            }
            tx.execute(
                "UPDATE daily_campaign SET cancel_reason = ?2 WHERE trigger_key = ?1",
                params![key, reason],
            )?;
            Ok(())
        })
    }
}

fn position(tx: &Connection, key: &str) -> Result<(DailyCampaign, CampaignPosition)> {
    let registration = registration(tx, key)?.ok_or(Rejection::Stale)?;
    let campaign = registration.campaign;
    let cursor = trigger::read_cursor(tx, key)?;
    let position = CampaignPosition {
        requested: campaign.requested_days(),
        queued_through: campaign
            .requested_prefix(&cursor)
            .map_err(CommandError::Selection)?,
        settled_through: registration.settled,
        stage_capacity: campaign.stage_capacity(),
        active_fetch_reservations: active_fetches(tx, key)?,
        cancel_reason: registration.cancellation,
    };
    Ok((campaign, position))
}

fn registration(conn: &Connection, key: &str) -> Result<Option<Registration>> {
    let row = conn
        .query_row(
            "SELECT CASE WHEN length(declaration) BETWEEN 1 AND ?2 THEN declaration END,
                pin,settled_prefix,cancel_reason,apply_scope,apply_target
         FROM daily_campaign WHERE trigger_key = ?1",
            params![key, MAX_DECLARATION_BYTES as i64],
            |row| {
                Ok((
                    row.get::<_, Option<Vec<u8>>>(0)?,
                    row.get::<_, Vec<u8>>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, Vec<u8>>(5)?,
                ))
            },
        )
        .optional()?;
    row.map(|(bytes, pin, settled, cancellation, scope, target_bytes)| {
        let bytes = bytes.ok_or(CommandError::Format)?;
        let spec: DailyCampaignSpec =
            serde_json::from_slice(&bytes).map_err(|_| CommandError::Format)?;
        let campaign = DailyCampaign::prepare(spec).map_err(|_| CommandError::Format)?;
        let target: CampaignApplyTarget =
            serde_json::from_slice(&target_bytes).map_err(|_| CommandError::Format)?;
        require(
            campaign.canonical_bytes() == bytes
                && campaign.pin().as_slice() == pin
                && campaign.trigger() == key
                && (0..=campaign.requested_days()).contains(&settled)
                && target.pin()? == campaign.spec().apply_scope
                && target.scope.digest() == scope
                && serde_json::to_vec(&target).map_err(|_| CommandError::Format)? == target_bytes,
        )?;
        Ok(Registration {
            campaign,
            target,
            settled,
            cancellation,
        })
    })
    .transpose()
}

fn active_fetches(conn: &Connection, key: &str) -> Result<i64> {
    // Uses the partial index, independent of acknowledged or settled history.
    Ok(conn.query_row(
        "SELECT (SELECT count(*) FROM daily_campaign_stage WHERE trigger_key = ?1 AND stage_commit IS NULL)
              + (SELECT count(*) FROM daily_campaign_stage_repair WHERE trigger_key = ?1 AND stage_commit IS NULL)",
        [key],
        |row| row.get(0),
    )?)
}

fn stage_binding(conn: &Connection, run: &str) -> Result<Option<(InvocationId, String, i64)>> {
    Ok(conn.query_row(
        "SELECT run,revision,task,trigger_key,member_index FROM daily_campaign_stage WHERE run = ?1",
        [run], |row| Ok((read_id(row)?, row.get(3)?, row.get(4)?)),
    ).optional()?)
}

/// Invocation, campaign key, member index and any owner repair record.
type FetchBinding = (InvocationId, String, i64, Option<repair::RepairBinding>);

/// The original stage fetch or an owner repair fetch for one member.
fn fetch_binding(conn: &Connection, run: &str) -> Result<Option<FetchBinding>> {
    if run.starts_with(REPAIR_RUN_PREFIX) {
        return Ok(repair::repair_binding(conn, run)?.map(|binding| {
            (
                binding.id.clone(),
                binding.key.clone(),
                binding.index,
                Some(binding),
            )
        }));
    }
    Ok(stage_binding(conn, run)?.map(|(id, key, index)| (id, key, index, None)))
}

pub(super) fn stage_claim_allowed(
    conn: &Connection,
    id: &InvocationId,
    campaign_route: bool,
) -> Result<bool> {
    if !id
        .run
        .starts_with(flow_model::native_task::TRIGGER_RUN_PREFIX)
        && !id.run.starts_with(REPAIR_RUN_PREFIX)
    {
        return Ok(!campaign_route);
    }
    let Some((stored, key, _, _)) = fetch_binding(conn, &id.run)? else {
        return Ok(!campaign_route);
    };
    Ok(campaign_route
        && stored == *id
        && registration(conn, &key)?.is_some_and(|record| record.cancellation.is_none()))
}

fn stage_invocation(campaign: &DailyCampaign, index: i64, run: String) -> Invocation {
    let producer = &campaign.spec().producer;
    let request = campaign
        .stage_request(index)
        .expect("checked campaign index");
    let inputs = blob_digest(&request.payload);
    Invocation {
        id: InvocationId {
            run,
            revision: inputs.clone(),
            task: producer.task.clone(),
        },
        definition: producer.definition.clone(),
        inputs,
        output_contract: producer.output_contract.clone(),
        loss_policy: if retry_safe_source(campaign) {
            LossPolicy::RetrySafe
        } else {
            LossPolicy::Hold
        },
    }
}

fn retry_safe_source(campaign: &DailyCampaign) -> bool {
    let producer = &campaign.spec().producer;
    producer.definition == blob_digest(LOCAL_STAGE_DEFINITION)
        && producer.output_contract == blob_digest(LOCAL_STAGE_OUTPUT)
}

fn stage_commit(fence: &Fence) -> String {
    format!("campaign-stage:{}", fence.attempt)
}

fn stage_slot(campaign: &DailyCampaign, member: Member) -> (String, String) {
    let binding = blob_digest(
        format!(
            "rustflow/daily-campaign-stage-slot/v1\0{}",
            campaign.trigger()
        )
        .as_bytes(),
    );
    let coordinate = blob_digest(format!("{binding}\0{}", member.day).as_bytes());
    (
        format!("asset_binding:{binding}"),
        format!("asset_coordinate:{coordinate}"),
    )
}

fn stage_bundle(
    namespace: &str,
    campaign: &DailyCampaign,
    index: i64,
    staged: &StagedDay,
) -> Result<ResultBundle> {
    let (binding, coordinate) = stage_slot(
        campaign,
        campaign.member(index).ok_or(CommandError::Format)?,
    );
    let coverage = match staged {
        StagedDay::Artifact { reference } => {
            require(
                reference.s3_object().is_none()
                    && reference.byte_count() > 0
                    && reference.byte_count() <= campaign.spec().admission.max_stage_bytes_per_day,
            )?;
            Coverage::Materialized(reference.clone())
        }
        StagedDay::CompletedEmpty => Coverage::CompletedEmpty,
    };
    ResultBundle::new(
        namespace,
        ProposedOutcome::Succeeded {
            outputs: vec![OutputEvidence {
                binding,
                coordinate,
                coverage,
            }],
            returned: None,
            checks: vec![],
        },
    )
    .map_err(CommandError::Selection)
}

fn read_stage_value(bundle: &ResultBundle) -> Result<StagedDay> {
    let Some([slot]) = bundle
        .materialized_outputs()
        .or_else(|| bundle.empty_outputs())
    else {
        return Err(Rejection::Conflict.into());
    };
    match &slot.coverage {
        Coverage::Materialized(reference) => Ok(StagedDay::Artifact {
            reference: reference.clone(),
        }),
        Coverage::CompletedEmpty => Ok(StagedDay::CompletedEmpty),
        _ => Err(Rejection::Conflict.into()),
    }
}

pub(super) fn validate_stage_completion(
    tx: &Connection,
    completion: &Completion,
    bundle: Option<&ResultBundle>,
    verified_artifact: bool,
) -> Result<bool> {
    let run = &completion.fence.invocation.run;
    if !run.starts_with(flow_model::native_task::TRIGGER_RUN_PREFIX)
        && !run.starts_with(REPAIR_RUN_PREFIX)
    {
        return Ok(false);
    }
    let Some((id, key, index, repair)) = fetch_binding(tx, run)? else {
        return Ok(false);
    };
    require(id == completion.fence.invocation)?;
    let campaign = registration(tx, &key)?
        .ok_or(CommandError::Format)?
        .campaign;
    if let Some(binding) = &repair {
        // A repair is accepted only as the exact authorized replacement.
        repair::verified_repair(tx, &campaign, binding)?;
        let bundle = bundle.ok_or(Rejection::Conflict)?;
        require(
            completion.status == OutcomeStatus::Succeeded
                && completion.commit == stage_commit(&completion.fence)
                && binding.authorization.admits(&read_stage_value(bundle)?),
        )?;
    }
    if completion.status == OutcomeStatus::Failed {
        require(
            bundle.is_none()
                && retry_safe_source(&campaign)
                && completion.commit == stage_commit(&completion.fence)
                && completion.outcome == blob_digest(INVALID_PINNED_ROWS),
        )?;
        return Ok(true);
    }
    let bundle = bundle.ok_or(Rejection::Conflict)?;
    let value = read_stage_value(bundle)?;
    require(verified_artifact || matches!(value, StagedDay::CompletedEmpty))?;
    require(
        stage_bundle(
            &completion.fence.deployment.namespace,
            &campaign,
            index,
            &value,
        )? == *bundle,
    )?;
    Ok(true)
}

pub(super) fn record_stage_completion(tx: &Connection, completion: &Completion) -> Result<()> {
    let table = if completion
        .fence
        .invocation
        .run
        .starts_with(REPAIR_RUN_PREFIX)
    {
        "daily_campaign_stage_repair"
    } else {
        "daily_campaign_stage"
    };
    require(
        tx.execute(
            &format!(
                "UPDATE {table} SET stage_commit = ?1 WHERE run = ?2 AND stage_commit IS NULL"
            ),
            params![completion.commit, completion.fence.invocation.run],
        )? == 1,
    )
}
