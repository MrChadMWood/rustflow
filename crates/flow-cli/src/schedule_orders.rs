//! Typed orders declaration and observation for one schedule occurrence.
use super::schedule_profile::{Config, Orders};
use crate::capture_batch::CaptureBatch;
use flow_core::{
    capture_order::InitialBoundary,
    schedule::{DailyCivilSchedule, PendingScheduleOccurrence, ScheduleAdmission},
};
use flow_model::{
    Error,
    artifact_ref::ArtifactRef,
    identity::blob_digest,
    native_task::{
        Checkpoint, Completion, Deployment, EmptyCapture, InvocationId, OutcomeStatus, Receipt,
        TaskCommands,
    },
    native_trigger::CatalogTaskCut,
    result_bundle::{
        Coverage, EmptyOutputSlot, MaterializedOutputContract, OutputEvidence, ProposedOutcome,
        ResultBundle,
    },
};
use flow_runtime::{
    operator_recovery::unix_inbox::trusted_parents,
    orders_snapshot::{self, STREAM, V1, V2},
};
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::{CommandError, ScheduledEmptyCapture, SqliteTaskStore},
    schedule_wake::{
        BatchOperands, CallerCommandFiles, OccurrenceCommand, RetainedWakeAdmission, WakeError,
    },
};
use std::{
    path::Path,
    time::{Duration, Instant},
};

const INVALID: Error = Error("DAILY_OPERATOR_INVALID_EMPTY_ORDERS");
const UNCONFIRMED: Error = Error("DAILY_OPERATOR_EMPTY_CAPTURE_UNCONFIRMED");
const INVALID_BATCH: Error = Error("DAILY_OPERATOR_INVALID_BATCH_ORDERS");
const BATCH_UNCONFIRMED: Error = Error("DAILY_OPERATOR_BATCH_CAPTURE_UNCONFIRMED");

pub(crate) struct Prepared {
    predecessor: Checkpoint,
    capture: EmptyCapture,
    batch: Option<CaptureBatch>,
}

pub(crate) struct VerifiedBatch {
    cas: LocalArtifacts,
    rows: String,
}

impl Orders {
    pub(crate) fn prepare(
        &self,
        namespace: &str,
        slot: Option<EmptyOutputSlot>,
    ) -> Result<Prepared, Error> {
        let schema = match self.schema_version {
            1 => orders_snapshot::schema(&V1),
            2 => orders_snapshot::schema(&V2),
            _ => return Err(INVALID),
        };
        let predecessor = Checkpoint {
            revision: self.expected_revision,
            cursor: (self.after != 0).then(|| orders_snapshot::cursor(self.after)),
        };
        let capture = EmptyCapture {
            source: STREAM.into(),
            expected_revision: predecessor.revision,
            next_cursor: orders_snapshot::cursor(self.through),
            window: orders_snapshot::window(self.after, self.through, &self.snapshot_sha256),
            schema,
        };
        let batch = self
            .member
            .as_ref()
            .map(|member| {
                if !flow_model::identity::is_event_id("workspace", namespace) {
                    return Err(INVALID_BATCH);
                }
                let artifact = ArtifactRef::local(namespace, &member.sha256, member.bytes)?;
                match slot {
                    Some(slot) => registered_batch(namespace, slot, artifact),
                    None => CaptureBatch::new(namespace, STREAM, artifact),
                }
            })
            .transpose()
            .map_err(|_| INVALID_BATCH)?;
        Ok(Prepared {
            predecessor,
            capture,
            batch,
        })
    }

    pub(crate) fn verify(
        &self,
        prepared: &Prepared,
        db: &Path,
        deployment: &Deployment,
        uid: u32,
    ) -> Result<Option<VerifiedBatch>, Error> {
        let invalid = if prepared.is_batch() {
            INVALID_BATCH
        } else {
            INVALID
        };
        let poll = orders_snapshot::observe(
            &self.snapshot,
            &self.snapshot_sha256,
            &prepared.predecessor,
            self.after,
            self.through,
        )
        .map_err(|_| invalid)?;
        if poll.capture != prepared.capture {
            return Err(invalid);
        }
        match (poll.rows, &prepared.batch) {
            (None, None) => Ok(None),
            (Some(rows), Some(batch))
                if rows.len() as u64 == batch.artifact.byte_count()
                    && blob_digest(rows.as_bytes()) == batch.artifact.blob_digest() =>
            {
                let root = db.parent().ok_or(invalid)?.join("cas");
                trusted_parents(&root, uid).map_err(|_| invalid)?;
                let cas =
                    LocalArtifacts::open(&root, &deployment.namespace).map_err(|_| invalid)?;
                Ok(Some(VerifiedBatch { cas, rows }))
            }
            _ => Err(invalid),
        }
    }
}

fn registered_batch(
    namespace: &str,
    slot: EmptyOutputSlot,
    artifact: ArtifactRef,
) -> Result<CaptureBatch, Error> {
    let outputs = MaterializedOutputContract::new(vec![slot.clone()])?;
    let bundle = ResultBundle::new(
        namespace,
        ProposedOutcome::Succeeded {
            returned: None,
            checks: vec![],
            outputs: vec![OutputEvidence {
                coordinate: slot.coordinate,
                binding: slot.binding,
                coverage: Coverage::Materialized(artifact.clone()),
            }],
        },
    )?;
    Ok(CaptureBatch {
        artifact,
        outputs,
        bundle,
    })
}

impl Prepared {
    /// The installed backfill supports exactly the stock, one-occurrence
    /// orders declaration. Construct the cut without opening its source.
    pub(crate) fn stock_cut(
        &self,
        config: &Config,
        deployment: &Deployment,
        key: &str,
    ) -> Result<CatalogTaskCut, Error> {
        if !self.is_batch() && config.definition != blob_digest(orders_snapshot::READER) {
            return Err(INVALID);
        }
        self.cut(config, deployment, key)
    }

    fn empty_operands(&self) -> ScheduledEmptyCapture<'_> {
        ScheduledEmptyCapture {
            predecessor: &self.predecessor,
            capture: &self.capture,
        }
    }

    fn batch_operands<'a>(&'a self, batch: &'a CaptureBatch) -> BatchOperands<'a> {
        BatchOperands {
            predecessor: &self.predecessor,
            capture: &self.capture,
            outputs: &batch.outputs,
            bundle: &batch.bundle,
        }
    }

    pub(super) fn is_batch(&self) -> bool {
        self.batch.is_some()
    }

    fn outcome(&self) -> Option<String> {
        match &self.batch {
            Some(batch) => self
                .capture
                .batch_outcome_digest(&batch.bundle.outcome_digest()),
            None => self.capture.outcome_digest(),
        }
    }

    fn unconfirmed(&self) -> Error {
        if self.is_batch() {
            BATCH_UNCONFIRMED
        } else {
            UNCONFIRMED
        }
    }

    pub(super) fn cut(
        &self,
        config: &Config,
        deployment: &Deployment,
        key: &str,
    ) -> Result<CatalogTaskCut, Error> {
        if let Some(batch) = &self.batch {
            self.batch_operands(batch)
                .cut(deployment, &config.trigger, key, &config.task)
        } else {
            self.empty_operands().cut(
                deployment,
                &config.trigger,
                key,
                &config.task,
                &config.definition,
            )
        }
        .map_err(|_| INVALID)
    }

    pub(super) fn provision(
        &self,
        store: &mut SqliteTaskStore,
        schedule: &DailyCivilSchedule<'_>,
        key: &str,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<(), CommandError> {
        if let Some(batch) = &self.batch {
            store.provision_daily_batch_capture_schedule(
                schedule,
                key,
                &self.batch_operands(batch),
                charge,
            )
        } else {
            store.provision_daily_empty_capture_schedule(
                schedule,
                key,
                &self.empty_operands(),
                charge,
            )
        }
    }

    pub(super) fn admit(
        &self,
        files: &mut CallerCommandFiles,
        command: &OccurrenceCommand,
        store: &mut SqliteTaskStore,
        schedule: &DailyCivilSchedule<'_>,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<ScheduleAdmission, WakeError<CommandError>> {
        if let Some(batch) = &self.batch {
            files.admit_batch_capture(
                command,
                store,
                schedule,
                &self.batch_operands(batch),
                charge,
            )
        } else {
            files.admit_empty_capture(command, store, schedule, &self.empty_operands(), charge)
        }
    }

    pub(super) fn lookup(
        &self,
        files: &CallerCommandFiles,
        deployment: &Deployment,
        schedule: &DailyCivilSchedule<'_>,
        store: &SqliteTaskStore,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Option<RetainedWakeAdmission>, WakeError<CommandError>> {
        if let Some(batch) = &self.batch {
            files.resolve_batch_capture_admission(
                deployment,
                schedule,
                store,
                &self.batch_operands(batch),
                charge,
            )
        } else {
            files.resolve_empty_capture_admission(
                deployment,
                schedule,
                store,
                &self.empty_operands(),
                charge,
            )
        }
    }

    /// A sealed selection already retains the exact command, so it does not
    /// use the wake caller's one-shot occurrence file.
    #[allow(dead_code, reason = "used only by the stock flow-local binary")]
    pub(crate) fn admit_selected(
        &self,
        store: &mut SqliteTaskStore,
        deployment: &Deployment,
        schedule: &DailyCivilSchedule<'_>,
        occurrence: &PendingScheduleOccurrence,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<ScheduleAdmission, Error> {
        match &self.batch {
            Some(batch) => store.admit_scheduled_batch_capture(
                deployment,
                schedule,
                occurrence,
                &self.batch_operands(batch),
                charge,
            ),
            None => store.admit_scheduled_empty_capture(
                deployment,
                schedule,
                occurrence,
                &self.empty_operands(),
                charge,
            ),
        }
        .map_err(|_| self.unconfirmed())
    }

    #[allow(dead_code, reason = "used only by the stock flow-local binary")]
    pub(crate) fn lookup_selected(
        &self,
        store: &SqliteTaskStore,
        schedule: &DailyCivilSchedule<'_>,
        occurrence: &PendingScheduleOccurrence,
    ) -> Result<Option<InvocationId>, Error> {
        let deployment = store.deployment();
        match &self.batch {
            Some(batch) => store.lookup_scheduled_batch_capture_admission(
                deployment,
                schedule,
                occurrence,
                &self.batch_operands(batch),
            ),
            None => store.lookup_scheduled_empty_capture_admission(
                deployment,
                schedule,
                occurrence,
                &self.empty_operands(),
            ),
        }
        .map_err(|_| self.unconfirmed())
    }

    #[allow(dead_code, reason = "used only by the stock flow-local binary")]
    pub(crate) fn cancel_selected(
        &self,
        store: &mut SqliteTaskStore,
        deployment: &Deployment,
        schedule: &DailyCivilSchedule<'_>,
        occurrence: &PendingScheduleOccurrence,
        reason: &str,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<(), CommandError> {
        match &self.batch {
            Some(batch) => store.cancel_scheduled_batch_capture(
                deployment,
                schedule,
                occurrence,
                &self.batch_operands(batch),
                reason,
                charge,
            ),
            None => store.cancel_scheduled_empty_capture(
                deployment,
                schedule,
                occurrence,
                &self.empty_operands(),
                reason,
                charge,
            ),
        }
    }

    /// Call only on a freshly acknowledged typed admission. Once the claim
    /// is obtained, any unknown return is resolved by exact receipt lookup.
    pub(crate) fn finish(
        &self,
        store: &mut SqliteTaskStore,
        id: &InvocationId,
        verified: Option<&VerifiedBatch>,
    ) -> Result<Receipt, Error> {
        let unconfirmed = self.unconfirmed();
        let outcome = self.outcome().ok_or(unconfirmed)?;
        let worker = store
            .register_worker("local-scheduled-orders")
            .map_err(|_| unconfirmed)?;
        let admission = store
            .claim(id, &worker, 35_000)
            .map_err(|_| unconfirmed)?
            .ok_or(unconfirmed)?;
        let completion = Completion {
            commit: format!("local:{}", admission.fence.attempt),
            fence: admission.fence,
            status: OutcomeStatus::Succeeded,
            outcome,
        };
        if let Some(batch) = &self.batch {
            let verified = verified.ok_or(unconfirmed)?;
            let deadline = Instant::now() + Duration::from_secs(5);
            let limit = batch.artifact.byte_count();
            let artifact = verified
                .cas
                .install(verified.rows.as_bytes(), limit, deadline)
                .map_err(|_| unconfirmed)?;
            if artifact != batch.artifact {
                return Err(unconfirmed);
            }
            store.complete_local_capture_batch(
                &completion,
                &batch.bundle,
                &self.capture,
                &verified.cas,
                limit,
                deadline,
            )
        } else {
            store.complete_empty_capture(&completion, &self.capture)
        }
        .map_err(|_| unconfirmed)
    }

    pub(super) fn resolve(
        &self,
        store: &SqliteTaskStore,
        id: &InvocationId,
    ) -> Result<Option<Receipt>, Error> {
        let unconfirmed = self.unconfirmed();
        let evidence = store
            .read_catalog_invocation(id)
            .map_err(|_| unconfirmed)?
            .ok_or(unconfirmed)?;
        let Some(receipt) = evidence.accepted else {
            return Ok(None);
        };
        Ok(Some(self.resolve_receipt(store, id, receipt)?))
    }

    pub(crate) fn resolve_receipt(
        &self,
        store: &SqliteTaskStore,
        id: &InvocationId,
        receipt: Receipt,
    ) -> Result<Receipt, Error> {
        let unconfirmed = self.unconfirmed();
        let completion = &receipt.completion;
        if &completion.fence.invocation != id
            || &completion.fence.deployment != store.deployment()
            || completion.fence.epoch != 1
            || completion.commit != format!("local:{}", completion.fence.attempt)
            || completion.status != OutcomeStatus::Succeeded
            || self.outcome().as_deref() != Some(completion.outcome.as_str())
        {
            return Err(unconfirmed);
        }
        if let Some(batch) = &self.batch {
            if !batch
                .matches_retained(store, &self.capture, &completion.commit)
                .map_err(|_| unconfirmed)?
            {
                return Err(unconfirmed);
            }
            return Ok(receipt);
        }
        let retained = store
            .read_completed_empty_capture(
                STREAM,
                InitialBoundary {
                    revision: self.capture.revision().ok_or(INVALID)?,
                    commit: &receipt.completion.commit,
                },
                &self.capture.window,
            )
            .map_err(|_| UNCONFIRMED)?;
        if retained.as_ref() != Some(&receipt) {
            return Err(UNCONFIRMED);
        }
        Ok(receipt)
    }
}
