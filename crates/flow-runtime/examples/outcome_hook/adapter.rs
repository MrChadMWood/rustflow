//! Private, explicit SQLite adapter. The caller supplies one trusted producer
//! identity and an independently configured notification cut. Only a separate
//! catalog writer can publish that cut.

use flow_model::{
    identity::blob_digest,
    native_task::{
        Deployment, Invocation, InvocationId, OutcomeStatus, Rejection, TRIGGER_RUN_PREFIX,
        TaskCommands,
    },
    native_trigger::{CatalogTaskCut, TriggerEvaluation, TriggerRequest},
};
use flow_store::native_task::{CommandError, SqliteTaskStore};
use std::path::Path;

type Result<T> = std::result::Result<T, CommandError>;

pub(super) struct OutcomeHook<'a> {
    path: &'a Path,
    deployment: &'a Deployment,
    producer: &'a InvocationId,
    target: &'a CatalogTaskCut,
    trigger: String,
}

impl<'a> OutcomeHook<'a> {
    pub(super) fn new(
        path: &'a Path,
        deployment: &'a Deployment,
        producer: &'a InvocationId,
        target: &'a CatalogTaskCut,
    ) -> Result<Self> {
        if !producer.is_valid()
            || producer.run.starts_with(TRIGGER_RUN_PREFIX)
            || producer.task == target.task
            || target.inputs != blob_digest(b"[]")
            || target.digest().is_none()
        {
            return Err(Rejection::Invalid.into());
        }
        // One slot per configured producer. Do not include the target or
        // receipt in the slot identity: substitutions must conflict, not fork.
        let trigger = format!(
            "outcome-hook-v1:{}",
            blob_digest(
                format!("{}\0{}\0{}", producer.run, producer.revision, producer.task).as_bytes()
            )
        );
        Ok(Self {
            path,
            deployment,
            producer,
            target,
            trigger,
        })
    }

    pub(super) fn trigger(&self) -> &str {
        &self.trigger
    }

    pub(super) fn observe(&self) -> Result<Option<TriggerEvaluation>> {
        let reader = SqliteTaskStore::open_read_only(self.path)?;
        if reader.deployment() != self.deployment {
            return Err(Rejection::Stale.into());
        }
        let Some(point) = reader.read_catalog_invocation(self.producer)? else {
            return Ok(None);
        };
        let Some(receipt) = point.accepted.filter(|_| point.recovery_hold.is_none()) else {
            return Ok(None);
        };
        let completion = receipt.completion;
        if completion.status != OutcomeStatus::Succeeded {
            return Ok(None);
        }
        if &completion.fence.deployment != self.deployment {
            return Err(Rejection::Stale.into());
        }
        let request = TriggerRequest::for_catalog_task(&completion.commit, self.target)
            .ok_or(Rejection::Invalid)?;
        // Existing exact evaluation replay compares these bytes and the
        // request together. This cursor is evidence, not a scan position.
        let next_cursor = serde_json::to_vec(&completion).map_err(|_| CommandError::Format)?;
        Ok(Some(TriggerEvaluation {
            trigger: self.trigger.clone(),
            id: "committed-success-v1".into(),
            expected_revision: 0,
            next_cursor,
            requests: vec![request],
        }))
    }

    fn writer(&self) -> Result<SqliteTaskStore> {
        let writer = SqliteTaskStore::open(self.path)?;
        if writer.deployment() != self.deployment {
            return Err(Rejection::Stale.into());
        }
        Ok(writer)
    }

    // No write until an independent SQLite connection has seen acceptance.
    // The active-deployment writer fences the subsequent transaction, and
    // acceptance is immutable between those two transactions.
    pub(super) fn record(&self) -> Result<Option<TriggerEvaluation>> {
        let Some(evaluation) = self.observe()? else {
            return Ok(None);
        };
        self.writer()?.accept_trigger_evaluation(&evaluation)?;
        Ok(Some(evaluation))
    }

    // Checked consumer: reconstruct the observation, then match the exact
    // durable evaluation before using the ordinary trigger delivery route.
    pub(super) fn deliver(&self) -> Result<Option<Invocation>> {
        let Some(expected) = self.observe()? else {
            return Ok(None);
        };
        let mut writer = self.writer()?;
        let Some(retained) = writer.lookup_trigger_evaluation(&expected.trigger, &expected.id)?
        else {
            return Ok(None);
        };
        if retained != expected {
            return Err(Rejection::Conflict.into());
        }
        let run = writer.create_or_get_trigger_run(&expected.trigger, &expected.requests[0])?;
        let Some(task) = writer.plan_catalog_trigger_task(&run)? else {
            return Ok(None);
        };
        writer.acknowledge_trigger_request(&run)?;
        Ok(Some(task))
    }
}
