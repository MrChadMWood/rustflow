//! One exact workspace-derived update and one owner-selected scalar target.

use super::{SensorEvaluationOrigin, TriggerRequest, catalog, require, valid_key};
use crate::{
    MappedConditionQuery, Snapshot,
    native_task::{CommandError, Invocation, Rejection, Result},
};
use flow_model::{identity::blob_digest, native_trigger::CatalogTaskCut};
use serde_json::Value;

const TRIGGER_PREFIX: &str = "ordinary-sensor-v1:mapped-condition-v1:";

pub(super) fn reserves_trigger(trigger: &str) -> bool {
    trigger.starts_with(TRIGGER_PREFIX)
}

pub(super) struct MappedPolicy {
    pub(super) report: Value,
    request: Option<TriggerRequest>,
    commitment: String,
}

impl MappedPolicy {
    pub(super) fn read(
        origin: &SensorEvaluationOrigin<'_>,
        snapshot: &Snapshot<'_>,
        query: MappedConditionQuery<'_>,
        target: &CatalogTaskCut,
    ) -> Result<Self> {
        require(
            origin
                .trigger
                .strip_prefix(TRIGGER_PREFIX)
                .is_some_and(valid_key)
                && query.at.cut.namespace == origin.deployment.namespace,
        )?;
        let cut = catalog::sensor_target_digest(target)?;
        let (report, update) = snapshot
            .mapped_condition_evidence(query)
            .map_err(CommandError::Selection)?;
        let request = update
            .map(|key| TriggerRequest::for_catalog_cut(&key, &cut).ok_or(Rejection::Invalid))
            .transpose()?;
        let proposal = request.as_ref().map(|r| (&r.key, &r.payload));
        let bytes = serde_json::to_vec(&(&report, proposal)).map_err(|_| Rejection::Invalid)?;
        Ok(Self {
            report,
            request,
            commitment: blob_digest(&bytes),
        })
    }

    pub(super) fn invocation_inputs(&self, source: &str, target: &str) -> String {
        blob_digest(
            format!(
                "rustflow/sensor-mapped-catalog-input/v1\0{source}\0{target}\0{}",
                self.commitment
            )
            .as_bytes(),
        )
    }

    /// Validate every offer before coalescing identical logical requests. A
    /// bad offer cannot hide behind an eligible one or a duplicate.
    pub(super) fn check_requests(&self, requests: &[TriggerRequest]) -> Result<()> {
        if requests
            .iter()
            .any(|request| self.request.as_ref() != Some(request))
        {
            return Err(Rejection::Conflict.into());
        }
        Ok(())
    }
}

impl SensorEvaluationOrigin<'_> {
    /// Prepare an ordinary evaluator and its sole permitted request (if
    /// eligible). The owner selects the Snapshot, exact workspace cuts and
    /// scalar target. The evaluator may omit the request.
    pub fn mapped_catalog_invocation(
        &self,
        task: &str,
        definition: &str,
        snapshot: &Snapshot<'_>,
        query: MappedConditionQuery<'_>,
        target: &CatalogTaskCut,
    ) -> Result<(Invocation, Option<TriggerRequest>)> {
        let mapped = MappedPolicy::read(self, snapshot, query, target)?;
        let invocation =
            self.catalog_invocation_with_policy(task, definition, &[target], Some(&mapped))?;
        Ok((invocation, mapped.request))
    }
}
