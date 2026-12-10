//! One bounded ordered-capture wake on the existing trigger ledger.
use super::*;
use crate::native_task::trigger::{
    TriggerEvaluation, TriggerRequest, accept_ordered_capture,
    dispatch::{insert_run, mark_delivered, read_binding},
    read_cursor, read_evaluation,
};
use flow_model::{identity::blob_digest, native_task::trigger_run_id};

pub(in crate::native_task) const SENSOR_TRIGGER_PREFIX: &str = "ordered-capture-sensor:";

pub(in crate::native_task) fn is_sensor_trigger(trigger: &str) -> bool {
    trigger.starts_with(SENSOR_TRIGGER_PREFIX)
}

/// Logical run chosen before deployment-owner approval of the exact binding.
pub fn ordered_sensor_run_id(
    namespace: &str,
    trigger: &str,
    scope: &ConsumptionScope,
    materialization: &str,
) -> Option<String> {
    if !is_sensor_trigger(trigger)
        || trigger == SENSOR_TRIGGER_PREFIX
        || !scope.is_in_namespace(namespace)
    {
        return None;
    }
    trigger_run_id(
        namespace,
        trigger,
        &scope.application_digest(materialization).ok()?,
    )
}

/// Explicit observation of an accepted source cut, not a timer or scan position.
pub struct OrderedCaptureWake<'a> {
    pub trigger: &'a str,
    pub expected_revision: i64,
    pub source_cut: i64,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct OrderedSensorAdmission {
    pub invocation: InvocationId,
    pub evaluation: String,
    pub request: String,
    pub revision: i64,
}

#[derive(PartialEq, Eq, Serialize, Deserialize)]
struct Cursor {
    scope: String,
    source: String,
    policy: String,
    cut: i64,
}

struct Evaluation {
    cursor: Cursor,
    record: TriggerEvaluation,
}

impl Evaluation {
    fn new(
        deployment: &Deployment,
        wake: &OrderedCaptureWake<'_>,
        exact: &ExactCaptureRequest,
        prepared: &OrderedSubmission,
    ) -> Result<Self> {
        let request = exact.as_request();
        let [input] = prepared.intent.inputs() else {
            return Err(Rejection::Invalid.into());
        };
        let run = ordered_sensor_run_id(
            &deployment.namespace,
            wake.trigger,
            prepared.intent.scope(),
            input,
        )
        .ok_or(Rejection::Invalid)?;
        require(
            run == prepared.invocation.id.run
                && wake.expected_revision >= 0
                && (request.cut..=capture_order::MAX_ORIGIN_CUT).contains(&wake.source_cut),
        )?;
        let cursor = Cursor {
            scope: prepared.intent.scope_digest(),
            source: request.source.into(),
            policy: request.policy.into(),
            cut: wake.source_cut,
        };
        let encode = |result: serde_json::Result<Vec<u8>>| result.map_err(|_| CommandError::Format);
        let payload = blob_digest(&encode(serde_json::to_vec(&(
            "rustflow/ordered-capture-sensor-plan/v1",
            deployment,
            &prepared.invocation,
            &prepared.admission,
            &prepared.raw,
        )))?);
        let id = blob_digest(&encode(serde_json::to_vec(&(
            "rustflow/ordered-capture-sensor-evaluation/v1",
            wake.trigger,
            wake.expected_revision,
            &cursor,
            &payload,
        )))?);
        Ok(Self {
            record: TriggerEvaluation {
                trigger: wake.trigger.into(),
                id,
                expected_revision: wake.expected_revision,
                next_cursor: encode(serde_json::to_vec(&cursor))?,
                requests: vec![TriggerRequest {
                    key: prepared.intent.operation().into(),
                    payload: payload.into_bytes(),
                }],
            },
            cursor,
        })
    }

    fn admission(&self, prepared: &OrderedSubmission) -> Result<OrderedSensorAdmission> {
        Ok(OrderedSensorAdmission {
            invocation: prepared.invocation.id.clone(),
            evaluation: self.record.id.clone(),
            request: self.record.requests[0].key.clone(),
            revision: self
                .record
                .validated_next_revision()
                .ok_or(Rejection::Invalid)?,
        })
    }

    fn resolve(
        &self,
        tx: &Connection,
        namespace: &str,
        prepared: &OrderedSubmission,
    ) -> Result<Option<OrderedSensorAdmission>> {
        let trigger = &self.record.trigger;
        let retained = read_evaluation(tx, trigger, &self.record.id)?;
        let request = &self.record.requests[0];
        let binding = read_binding(tx, trigger, &request.key)?;
        match (retained, binding) {
            (None, None) => Ok(None),
            (Some(retained), Some(binding))
                if retained == self.record
                    && binding.payload == request.payload
                    && !binding.pending
                    && binding.run_id.as_deref() == Some(prepared.invocation.id.run.as_str()) =>
            {
                let id = &prepared.invocation.id;
                if !read_invocation(tx, id)?
                    .is_some_and(|row| row.invocation == prepared.invocation)
                    || consumption::read_gated_recipe(tx, id)?.as_deref() != Some(&prepared.raw)
                    || !protected::gated_route(tx, id)?
                    || !consumption::read_intent_pins(tx, id, namespace)?.is_some_and(
                        |(intent, pin)| intent == prepared.intent && pin == prepared.admission,
                    )
                {
                    return Err(CommandError::Format);
                }
                self.admission(prepared).map(Some)
            }
            _ => Err(Rejection::Conflict.into()),
        }
    }

    fn check_cursor(&self, tx: &Connection) -> Result<()> {
        let head = read_cursor(tx, &self.record.trigger)?;
        if head.revision != self.record.expected_revision {
            return Err(Rejection::Stale.into());
        }
        if head.revision > 0 {
            let prior: Cursor =
                serde_json::from_slice(&head.value).map_err(|_| CommandError::Format)?;
            require(
                prior.scope == self.cursor.scope
                    && prior.source == self.cursor.source
                    && prior.policy == self.cursor.policy
                    && prior.cut <= self.cursor.cut,
            )?;
        }
        Ok(())
    }
}

impl SqliteTaskStore {
    /// Acknowledge only with the durable exact ordered declaration. An
    /// accepted logical run grants no reservation, claim, or target access.
    /// No source, destination or CAS I/O occurs in this transaction.
    pub fn wake_ordered_capture_sensor(
        &mut self,
        wake: &OrderedCaptureWake<'_>,
        load: OrderedCaptureLoad<'_>,
    ) -> Result<Option<OrderedSensorAdmission>> {
        let (exact, writes) = (load.exact, load.writes);
        let prepared = prepare(self, load)?;
        let evaluation = Evaluation::new(&self.deployment, wake, exact, &prepared)?;
        let submit =
            Self::prepare_ordered_sensor_submission(&prepared.invocation, writes, prepared.pin())?;
        self.write(|tx, deployment| {
            if let Some(retained) = evaluation.resolve(tx, &deployment.namespace, &prepared)? {
                return Ok(Some(retained));
            }
            evaluation.check_cursor(tx)?;
            let scope = prepared.intent.scope();
            let active = binding(tx, scope)?.ok_or(Rejection::Conflict)?;
            if !check(tx, &deployment.namespace, &active, &prepared.intent, exact, &prepared.recipe)? {
                return Ok(None);
            }
            let page = Self::read_pending_capture_page_in(
                tx,
                &deployment.namespace,
                &flow_model::native_selection::CaptureSelectionRequest {
                    cut: wake.source_cut,
                    exact_inputs: None,
                    ..exact.as_request()
                },
                true,
            )?;
            if !page.gaps.is_empty() || !page.selection.batches().first().is_some_and(|batch| {
                matches!(batch.batch.materializations.as_slice(), [input] if prepared.intent.inputs() == [input.id.clone()])
            }) {
                return Ok(None);
            }
            let admission = evaluation.admission(&prepared)?;
            accept_ordered_capture(tx, deployment, &evaluation.record)?;
            insert_run(tx, &admission.invocation.run, wake.trigger, &admission.request)?;
            submit(tx, deployment)?;
            if mark_delivered(tx, wake.trigger, &admission.request)? != 1 {
                return Err(CommandError::Format);
            }
            Ok(Some(admission))
        })
    }

    /// Resolve the exact acknowledged request without modifying trigger or task state.
    pub fn resolve_ordered_capture_sensor(
        &self,
        wake: &OrderedCaptureWake<'_>,
        load: OrderedCaptureLoad<'_>,
    ) -> Result<Option<OrderedSensorAdmission>> {
        let exact = load.exact;
        let prepared = prepare(self, load)?;
        let evaluation = Evaluation::new(&self.deployment, wake, exact, &prepared)?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        let retained = evaluation.resolve(&tx, &self.deployment.namespace, &prepared)?;
        tx.commit()?;
        Ok(retained)
    }
}
