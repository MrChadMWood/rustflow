//! One bounded ordered-capture wake on the existing trigger ledger.
use super::daily::{DailyDecision, DailyDisposition};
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

#[cfg(target_os = "linux")]
mod recovery;
#[cfg(target_os = "linux")]
pub(in crate::native_task) use recovery::validate_settled_history;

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
    pub daily: Option<&'a DailyPredecessorPolicy>,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct OrderedSensorRequest {
    pub invocation: InvocationId,
    pub evaluation: String,
    pub request: String,
    pub revision: i64,
}

#[derive(Debug, PartialEq, Eq)]
pub enum OrderedSensorDecision {
    Admit(OrderedSensorRequest, Option<DailyDecision>),
    BeforeExecution(OrderedSensorRequest, DailyDecision),
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct DailyPayload {
    plan: String,
    decision: DailyDecision,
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
    plan: String,
    daily: bool,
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
        let mut plan = blob_digest(&encode(serde_json::to_vec(&(
            "rustflow/ordered-capture-sensor-plan/v1",
            deployment,
            &prepared.invocation,
            &prepared.admission,
            &prepared.raw,
        )))?);
        if let Some(policy) = wake.daily {
            plan = blob_digest(&encode(serde_json::to_vec(&(plan, &cursor, policy)))?);
        }
        let id = blob_digest(&encode(serde_json::to_vec(&(
            "rustflow/ordered-capture-sensor-evaluation/v1",
            wake.trigger,
            wake.expected_revision,
            &cursor,
            &plan,
        )))?);
        Ok(Self {
            record: TriggerEvaluation {
                trigger: wake.trigger.into(),
                id,
                expected_revision: wake.expected_revision,
                next_cursor: encode(serde_json::to_vec(&cursor))?,
                requests: vec![TriggerRequest {
                    key: prepared.intent.operation().into(),
                    payload: plan.as_bytes().to_vec(),
                }],
            },
            cursor,
            plan,
            daily: wake.daily.is_some(),
        })
    }

    fn request(&self, prepared: &OrderedSubmission, key: &str) -> Result<OrderedSensorRequest> {
        Ok(OrderedSensorRequest {
            invocation: prepared.invocation.id.clone(),
            evaluation: self.record.id.clone(),
            request: key.into(),
            revision: self
                .record
                .validated_next_revision()
                .ok_or(Rejection::Invalid)?,
        })
    }

    fn wait_key(&self) -> String {
        // Retain the first definitive wait without consuming the key that
        // the repaired admission must use for its original logical run.
        blob_digest(
            format!(
                "rustflow/ordered-capture-sensor-repair-wait/v1\0{}",
                self.record.requests[0].key
            )
            .as_bytes(),
        )
    }

    fn daily_payload(&self, bytes: &[u8]) -> Result<DailyDecision> {
        let data: DailyPayload = serde_json::from_slice(bytes).map_err(|_| CommandError::Format)?;
        if data.plan != self.plan
            || serde_json::to_vec(&data).map_err(|_| CommandError::Format)? != bytes
        {
            return Err(Rejection::Conflict.into());
        }
        Ok(data.decision)
    }

    fn resolve(
        &self,
        tx: &Connection,
        namespace: &str,
        prepared: &OrderedSubmission,
    ) -> Result<Option<OrderedSensorDecision>> {
        let trigger = &self.record.trigger;
        let original = &self.record.requests[0];
        let Some(retained) = read_evaluation(tx, trigger, &self.record.id)? else {
            if read_binding(tx, trigger, &original.key)?.is_some() {
                return Err(Rejection::Conflict.into());
            }
            if let Some(wait) = read_binding(tx, trigger, &self.wait_key())? {
                require(
                    self.daily
                        && !wait.pending
                        && wait.run_id.is_none()
                        && self.daily_payload(&wait.payload)?.disposition
                            == DailyDisposition::WaitForRepair,
                )?;
            }
            return Ok(None);
        };
        let [request] = retained.requests.as_slice() else {
            return Err(CommandError::Format);
        };
        let mut expected = self.record.clone();
        let daily = if self.daily {
            let decision = self.daily_payload(&request.payload)?;
            if decision.disposition == DailyDisposition::WaitForRepair {
                expected.requests[0].key = self.wait_key();
            }
            expected.requests[0].payload = request.payload.clone();
            Some(decision)
        } else {
            None
        };
        if retained != expected {
            return Err(Rejection::Conflict.into());
        }
        let binding = read_binding(tx, trigger, &request.key)?.ok_or(CommandError::Format)?;
        require(!binding.pending && binding.payload == request.payload)?;
        let report = self.request(prepared, &request.key)?;
        let id = &prepared.invocation.id;
        let daily = match daily {
            Some(decision) if decision.disposition != DailyDisposition::Satisfied => {
                require(binding.run_id.is_none())?;
                return Ok(Some(OrderedSensorDecision::BeforeExecution(
                    report, decision,
                )));
            }
            daily => daily,
        };
        if binding.run_id.as_deref() != Some(id.run.as_str())
            || !read_invocation(tx, id)?.is_some_and(|row| row.invocation == prepared.invocation)
            || consumption::read_gated_recipe(tx, id)?.as_deref() != Some(&prepared.raw)
            || !protected::gated_route(tx, id)?
            || !consumption::read_intent_pins(tx, id, namespace)?
                .is_some_and(|(intent, pin)| intent == prepared.intent && pin == prepared.admission)
        {
            return Err(CommandError::Format);
        }
        Ok(Some(OrderedSensorDecision::Admit(report, daily)))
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
    ) -> Result<Option<OrderedSensorDecision>> {
        let (exact, writes) = (load.exact, load.writes);
        let prepared = prepare(&self.conn, &self.deployment.namespace, load)?;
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
            // Recheck the retained scope evidence before making a fresh
            // decision, including when both scope pin fields were cleared.
            // The verdict never enters readiness.
            #[cfg(target_os = "linux")]
            if capture::read_bound_check(tx, deployment)?.is_some() && (wake.daily.is_some() || tx.query_row(
                "SELECT EXISTS (SELECT 1 FROM trigger_evaluation
                 WHERE substr(trigger_key, 1, length(?1)) = ?1 AND trigger_key <> ?2)",
                params![SENSOR_TRIGGER_PREFIX, wake.trigger],
                |row| row.get::<_, bool>(0),
            )?) {
                return Err(Rejection::Conflict.into());
            }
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
            let mut record = evaluation.record.clone();
            let daily = if let Some(policy) = wake.daily {
                let Some(decision) = policy.assess(tx, deployment)? else {
                    return Ok(None);
                };
                let waiting = decision.disposition == DailyDisposition::WaitForRepair;
                if waiting {
                    let key = evaluation.wait_key();
                    if read_binding(tx, wake.trigger, &key)?.is_some() {
                        return Ok(None);
                    }
                    record.requests[0].key = key;
                }
                let payload = DailyPayload { plan: evaluation.plan.clone(), decision };
                record.requests[0].payload = serde_json::to_vec(&payload).map_err(|_| CommandError::Format)?;
                Some(payload.decision)
            } else {
                None
            };
            let request = evaluation.request(&prepared, &record.requests[0].key)?;
            accept_ordered_capture(tx, deployment, &record)?;
            let result = match daily {
                Some(decision) if decision.disposition != DailyDisposition::Satisfied => {
                    require(read_invocation(tx, &request.invocation)?.is_none())?;
                    OrderedSensorDecision::BeforeExecution(request, decision)
                }
                daily => {
                    insert_run(tx, &request.invocation.run, wake.trigger, &request.request)?;
                    submit(tx, deployment)?;
                    OrderedSensorDecision::Admit(request, daily)
                }
            };
            // Acknowledge the trigger decision even when it produced no run.
            if mark_delivered(tx, wake.trigger, &record.requests[0].key)? != 1 {
                return Err(CommandError::Format);
            }
            Ok(Some(result))
        })
    }

    /// Resolve the exact acknowledged request without modifying trigger or task state.
    pub fn resolve_ordered_capture_sensor(
        &self,
        wake: &OrderedCaptureWake<'_>,
        load: OrderedCaptureLoad<'_>,
    ) -> Result<Option<OrderedSensorDecision>> {
        let exact = load.exact;
        let prepared = prepare(&self.conn, &self.deployment.namespace, load)?;
        let evaluation = Evaluation::new(&self.deployment, wake, exact, &prepared)?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        let retained = evaluation.resolve(&tx, &self.deployment.namespace, &prepared)?;
        tx.commit()?;
        Ok(retained)
    }
}
