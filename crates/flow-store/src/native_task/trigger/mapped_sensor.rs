//! One exact workspace-derived update and one owner-selected scalar target.

use super::{
    SensorEvaluationOrigin, SensorTargetSlice, TriggerRequest, catalog, require,
    sensor_target_slice, valid_key,
};
use crate::{
    MappedConditionQuery, Snapshot,
    native_task::{CommandError, Invocation, Rejection, Result},
};
use flow_model::{identity::blob_digest, native_trigger::CatalogTaskCut};
use serde_json::Value;

const TRIGGER_PREFIX: &str = "ordinary-sensor-v1:mapped-condition-v1:";

pub(super) fn reserves_trigger(trigger: &str) -> bool {
    trigger.starts_with(TRIGGER_PREFIX) || trigger.starts_with(sensor_target_slice::TRIGGER_PREFIX)
}

#[doc(hidden)]
pub struct MappedSensorTarget<'a> {
    pub(super) cut: &'a CatalogTaskCut,
    scope: Option<&'a SensorTargetSlice>,
}

impl<'a> From<&'a CatalogTaskCut> for MappedSensorTarget<'a> {
    fn from(cut: &'a CatalogTaskCut) -> Self {
        Self { cut, scope: None }
    }
}

impl<'a> From<(&'a CatalogTaskCut, &'a SensorTargetSlice)> for MappedSensorTarget<'a> {
    fn from((cut, scope): (&'a CatalogTaskCut, &'a SensorTargetSlice)) -> Self {
        Self {
            cut,
            scope: Some(scope),
        }
    }
}

pub(super) struct MappedPolicy<'a> {
    pub(super) report: Value,
    pub(super) scope: Option<&'a SensorTargetSlice>,
    request: Option<TriggerRequest>,
    commitment: String,
}

impl<'a> MappedPolicy<'a> {
    pub(super) fn read(
        origin: &SensorEvaluationOrigin<'_>,
        snapshot: &Snapshot<'_>,
        query: MappedConditionQuery<'_>,
        target: MappedSensorTarget<'a>,
    ) -> Result<Self> {
        let prefix = if target.scope.is_some() {
            sensor_target_slice::TRIGGER_PREFIX
        } else {
            TRIGGER_PREFIX
        };
        require(
            origin.trigger.strip_prefix(prefix).is_some_and(valid_key)
                && query.at.cut.namespace == origin.deployment.namespace,
        )?;
        let cut = catalog::sensor_target_digest(target.cut)?;
        let (report, update) = snapshot
            .mapped_condition_evidence(query)
            .map_err(CommandError::Selection)?;
        let request = update
            .map(|key| TriggerRequest::for_catalog_cut(&key, &cut).ok_or(Rejection::Invalid))
            .transpose()?;
        let proposal = request.as_ref().map(|r| (&r.key, &r.payload));
        let bytes = if let Some(scope) = target.scope {
            serde_json::to_vec(&(&report, proposal, scope.keys()))
        } else {
            serde_json::to_vec(&(&report, proposal))
        }
        .map_err(|_| Rejection::Invalid)?;
        Ok(Self {
            report,
            scope: target.scope,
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
    pub fn mapped_catalog_invocation<'a>(
        &self,
        task: &str,
        definition: &str,
        snapshot: &Snapshot<'_>,
        query: MappedConditionQuery<'_>,
        target: impl Into<MappedSensorTarget<'a>>,
    ) -> Result<(Invocation, Option<TriggerRequest>)> {
        let target = target.into();
        let cut = target.cut;
        let mapped = MappedPolicy::read(self, snapshot, query, target)?;
        let invocation =
            self.catalog_invocation_with_policy(task, definition, &[cut], Some(&mapped))?;
        Ok((invocation, mapped.request))
    }
}
