//! One typed occurrence competing with the manual declaration at the same source position.
use super::{scheduled_capture::ScheduledEmptyCapture, *};
use crate::{
    native_task::{
        Admission, TaskCommands,
        capture_order::{
            SealedJsonCaptureState,
            declared_json::{MANUAL_RUN_PREFIX, read_state, sealed_json_capture_invocation},
        },
        protected::ClaimRoute,
    },
    schedule_wake::BatchOperands,
};
use flow_model::native_task::{Checkpoint, EmptyCapture, InvocationId, valid_digest};

pub(in crate::native_task) const TRIGGER_PREFIX: &str = "scheduled-sealed-json-v1:";
pub(super) const BATCH_INPUTS: &str = "rustflow/scheduled-sealed-json-batch-inputs/v1";
const TASK: &str = "capture-sealed-json";

pub(in crate::native_task) fn definition() -> &'static str {
    static PIN: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    PIN.get_or_init(|| blob_digest(b"rustflow/scheduled-sealed-json-reader/v1"))
}

pub fn sealed_json_schedule_trigger(source: &str, revision: i64) -> Option<String> {
    let id = sealed_json_capture_invocation(source, revision)?;
    Some(format!(
        "{TRIGGER_PREFIX}{}",
        id.run.strip_prefix(MANUAL_RUN_PREFIX)?
    ))
}

pub(super) fn require_position(
    tx: &Connection,
    trigger: &str,
    capture: &EmptyCapture,
) -> Result<()> {
    let id = sealed_json_capture_invocation(&capture.source, capture.expected_revision)
        .ok_or(Rejection::Invalid)?;
    require(
        sealed_json_schedule_trigger(&capture.source, capture.expected_revision).as_deref()
            == Some(trigger),
    )?;
    if read_invocation(tx, &id)?.is_some() {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

pub(in crate::native_task) fn require_manual_slot(
    tx: &Connection,
    id: &InvocationId,
) -> Result<()> {
    if let Some(position) = id.run.strip_prefix(MANUAL_RUN_PREFIX) {
        require(valid_digest(position))?;
        let admitted: bool = tx.query_row(
            "SELECT EXISTS (SELECT 1 FROM daily_schedule_admission WHERE trigger_key = ?1)",
            [format!("{TRIGGER_PREFIX}{position}")],
            |row| row.get(0),
        )?;
        if admitted {
            return Err(Rejection::Conflict.into());
        }
    }
    Ok(())
}

pub(in crate::native_task) fn is_root(tx: &Connection, id: &InvocationId) -> Result<bool> {
    if id.task != TASK
        || !id
            .run
            .starts_with(flow_model::native_task::TRIGGER_RUN_PREFIX)
    {
        return Ok(false);
    }
    Ok(read_invocation(tx, id)?.is_some_and(|stored| stored.invocation.definition == definition()))
}

pub struct SealedJsonSchedule<'a> {
    pub predecessor: &'a Checkpoint,
    pub capture: &'a EmptyCapture,
    pub batch: Option<BatchOperands<'a>>,
}

impl SealedJsonSchedule<'_> {
    pub fn cut(&self, deployment: &Deployment, trigger: &str, key: &str) -> Result<CatalogTaskCut> {
        require(
            flow_model::identity::is_event_id("workspace", &deployment.namespace)
                && sealed_json_schedule_trigger(
                    &self.capture.source,
                    self.capture.expected_revision,
                )
                .as_deref()
                    == Some(trigger),
        )?;
        let task = TASK;
        if let Some(batch) = &self.batch {
            require(batch.capture == self.capture && batch.predecessor == self.predecessor)?;
            let binding = batch.bind(deployment);
            let run =
                trigger_run_id(&deployment.namespace, trigger, key).ok_or(Rejection::Invalid)?;
            let cut = CatalogTaskCut {
                task: task.into(),
                definition: definition().into(),
                inputs: binding.pin_for(&run, task, definition())?,
                output_contract: batch.outputs.digest(),
            };
            binding.check(deployment, &cut.invocation(&run).ok_or(Rejection::Invalid)?)?;
            Ok(cut)
        } else {
            self.empty()
                .cut(deployment, trigger, key, task, definition())
        }
    }

    fn empty(&self) -> ScheduledEmptyCapture<'_> {
        ScheduledEmptyCapture {
            predecessor: self.predecessor,
            capture: self.capture,
        }
    }

    fn check(
        &self,
        deployment: &Deployment,
        schedule: &DailyCivilSchedule<'_>,
        key: &str,
    ) -> Result<()> {
        require(
            schedule.is_single_day()
                && self.cut(deployment, schedule.trigger(), key)? == *schedule.target(),
        )
    }
}

impl SqliteTaskStore {
    pub fn provision_sealed_json_schedule(
        &mut self,
        schedule: &DailyCivilSchedule<'_>,
        key: &str,
        operands: &SealedJsonSchedule<'_>,
    ) -> Result<()> {
        operands.check(&self.deployment, schedule, key)?;
        self.provision_capture_schedule(schedule, key, schedule.target(), &mut |_| Ok(()))
    }

    /// A freshly acknowledged admission is the only path to the private claim.
    pub fn claim_sealed_json_occurrence(
        &mut self,
        schedule: &DailyCivilSchedule<'_>,
        occurrence: &PendingScheduleOccurrence,
        operands: &SealedJsonSchedule<'_>,
    ) -> Result<Admission> {
        let deployment = self.deployment.clone();
        let key = &occurrence.request.key;
        operands.check(&deployment, schedule, key)?;
        require(
            schedule
                .occurrence_request(key, &mut |_| Ok(()))
                .map_err(CommandError::Schedule)?
                == occurrence.request,
        )?;
        let kind = match &operands.batch {
            Some(batch) => OccurrenceRoot::Batch {
                binding: &batch.bind(&deployment),
                allow_replay: false,
            },
            None => OccurrenceRoot::Empty {
                deployment: &deployment,
                request: &occurrence.request,
                capture: &operands.empty(),
            },
        };
        let ScheduleAdmission::Admitted(id) =
            self.admit_occurrence(schedule, &occurrence.evaluation_id, key, kind, &mut |_| {
                Ok(())
            })?
        else {
            return Err(Rejection::Conflict.into());
        };
        let task = schedule
            .target()
            .invocation(&id.run)
            .ok_or(CommandError::Format)?;
        require(task.id == id)?;
        let worker = self.register_worker("local-scheduled-sealed-json")?;
        self.claim_inner(
            &id,
            &worker,
            60_000,
            None,
            None,
            ClaimRoute::ScheduledSealedJson(&task),
        )?
        .ok_or(Rejection::Conflict.into())
    }

    pub fn read_sealed_json_occurrence(
        &self,
        schedule: &DailyCivilSchedule<'_>,
        occurrence: &PendingScheduleOccurrence,
        operands: &SealedJsonSchedule<'_>,
    ) -> Result<SealedJsonCaptureState> {
        require(self.conn.is_readonly(rusqlite::MAIN_DB)?)?;
        let deployment = &self.deployment;
        let key = &occurrence.request.key;
        operands.check(deployment, schedule, key)?;
        require(
            schedule
                .occurrence_request(key, &mut |_| Ok(()))
                .map_err(CommandError::Schedule)?
                == occurrence.request,
        )?;
        self.inspect_daily_schedule_occurrence(
            schedule,
            &occurrence.evaluation_id,
            key,
            &mut |_| Ok(()),
        )?;
        let kind = match &operands.batch {
            Some(batch) => OccurrenceRoot::Batch {
                binding: &batch.bind(deployment),
                allow_replay: false,
            },
            None => OccurrenceRoot::Empty {
                deployment,
                request: &occurrence.request,
                capture: &operands.empty(),
            },
        };
        let Some(id) = self.lookup_occurrence_admission(schedule, occurrence, kind)? else {
            return Ok(SealedJsonCaptureState::Unissued);
        };
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, deployment)?;
        require_position(&tx, schedule.trigger(), operands.capture)?;
        let (task, placement) = catalog_root(schedule.target(), &id.run)?;
        let state = read_state(
            &tx,
            deployment,
            &task,
            operands.capture,
            operands.batch.as_ref().map(|batch| batch.bundle),
            Some(&placement),
        )?;
        tx.commit()?;
        Ok(state)
    }
}
