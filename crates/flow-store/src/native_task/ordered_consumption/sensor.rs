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
pub(in crate::native_task) use recovery::validate_passive_history;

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
    /// Pinned by the deployment owner and compared with the native scope.
    pub required_pass: Option<&'a OrderedCapturePass>,
}

fn approved_pass(
    tx: &Connection,
    deployment: &Deployment,
    load: &OrderedCaptureLoad<'_>,
    wake: &OrderedCaptureWake<'_>,
) -> Result<Option<(Option<String>, bool)>> {
    #[cfg(target_os = "linux")]
    {
        let checks = capture::read_bound_checks(tx, deployment)?;
        let edge = match &load.boundary {
            OrderedCaptureBoundary::After(edge) => Some((edge.prior.into(), edge.first.into())),
            _ => None,
        };
        let required = scope_pass(tx, load.scope, &checks, edge.as_ref())?;
        if let (Some((_, original)), Some(requested), Some((prior, first))) =
            (&required, wake.required_pass, &edge)
            && requested != original
            && requested.evaluation_commit != original.evaluation_commit
            && prior.1 == original.slot.subject_commit
            && first.1 == requested.slot.subject_commit
            && first.1 != original.slot.subject_commit
            && wake.daily.is_none()
        {
            require(requested.is_valid())?;
            // A separately provisioned successor has no recipe until its
            // own exact evaluation is accepted. Never prepare it as ungated.
            if let Some(correction) = checks.get(1) {
                require(*requested == OrderedCapturePass::from_check(correction)?)?;
                require(!matches!(
                    correction.state,
                    super::super::PreviewTextCheckState::Accepted { .. }
                ))?;
            }
            return Ok(None);
        }
        require(
            required.as_ref().map(|(_, pin)| pin) == wake.required_pass
                && (required.is_none() || wake.daily.is_none()),
        )?;
        Ok(Some((
            required.map(|(digest, _)| digest),
            !checks.is_empty(),
        )))
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (tx, deployment, load);
        require(wake.required_pass.is_none())?;
        Ok(Some((None, false)))
    }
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

/// Authenticate the historical strict admission without deciding readiness or
/// requiring the delivery to have settled.
#[cfg(target_os = "linux")]
pub(in crate::native_task) fn verify_catalog_sensor_admission(
    tx: &Connection,
    deployment: &Deployment,
    id: &InvocationId,
    exact: &ExactCaptureRequest,
    scope: &ConsumptionScope,
    origin: InitialBoundary<'_>,
    initial: bool,
) -> Result<String> {
    let active = binding(tx, scope)?.ok_or(CommandError::Format)?;
    let request = exact.as_request();
    let raw = consumption::read_gated_recipe(tx, id)?.ok_or(CommandError::Format)?;
    let recipe = Recipe::parse(&raw)?;
    require(
        active.source == request.source
            && active.policy == request.policy
            && active.initial.borrowed() == origin
            && recipe.after_empty.is_none(),
    )?;
    // This catalog join describes the ungated two-delivery history.
    require(recipe.pass.is_none())?;
    let boundary = match (&recipe.edge, initial) {
        (None, true) => OrderedCaptureBoundary::Initial,
        (Some((prior, first)), false) if prior.borrowed() == origin => {
            OrderedCaptureBoundary::After(capture_order::CaptureOrderSuffix {
                prior: prior.borrowed(),
                first: first.borrowed(),
            })
        }
        _ => return Err(CommandError::Format),
    };
    let stored = read_invocation(tx, id)?.ok_or(CommandError::Format)?;
    require(stored.epoch == 1)?;
    let writes = hold::read_writes(tx, id, &deployment.namespace, 1)?;
    require(matches!(
        writes.scopes(),
        [flow_model::protected_admission::WriteScope::Resource(_)]
    ))?;
    let prepared = prepare(
        tx,
        &deployment.namespace,
        OrderedCaptureLoad {
            id,
            definition: &stored.invocation.definition,
            scope,
            exact,
            boundary,
            writes: &writes,
        },
        None,
    )?;
    require(prepared.raw == raw)?;
    Ok(catalog_evaluation(
        tx,
        deployment,
        exact,
        &prepared,
        if initial { 0 } else { 1 },
        None,
    )?
    .0)
}

/// Authenticate a settled PASS-gated admission against the immutable recipe,
/// scope binding, and retained evaluation, not the current trigger cursor.
#[cfg(target_os = "linux")]
pub(in crate::native_task) fn verify_catalog_pass_admission(
    tx: &Connection,
    deployment: &Deployment,
    id: &InvocationId,
    exact: &ExactCaptureRequest,
    scope: &ConsumptionScope,
    evaluation_commit: &str,
) -> Result<(PreviewLocalTextCheckBinding, String, OrderedSensorRequest)> {
    let active = binding(tx, scope)?.ok_or(CommandError::Format)?;
    let raw = consumption::read_gated_recipe(tx, id)?.ok_or(CommandError::Format)?;
    let recipe = Recipe::parse(&raw)?;
    require(recipe.after_empty.is_none())?;
    let checks = capture::read_bound_checks(tx, deployment)?;
    let required =
        scope_pass(tx, scope, &checks, recipe.edge.as_ref())?.ok_or(Rejection::Conflict)?;
    require(required.1.evaluation_commit == evaluation_commit)?;
    let (boundary, prior_revision) = match &recipe.edge {
        None => (OrderedCaptureBoundary::Initial, 0),
        Some((prior, first))
            if prior.borrowed() == active.initial.borrowed()
                && first.1 == required.1.slot.subject_commit
                && first.1 != prior.1 =>
        {
            (
                OrderedCaptureBoundary::After(capture_order::CaptureOrderSuffix {
                    prior: prior.borrowed(),
                    first: first.borrowed(),
                }),
                1,
            )
        }
        Some(_) => return Err(Rejection::Conflict.into()),
    };
    let stored = read_invocation(tx, id)?.ok_or(CommandError::Format)?;
    require(stored.epoch == 1)?;
    let writes = hold::read_writes(tx, id, &deployment.namespace, 1)?;
    require(matches!(
        writes.scopes(),
        [flow_model::protected_admission::WriteScope::Resource(_)]
    ))?;
    let prepared = prepare(
        tx,
        &deployment.namespace,
        OrderedCaptureLoad {
            id,
            definition: &stored.invocation.definition,
            scope,
            exact,
            boundary,
            writes: &writes,
        },
        Some(required.0.clone()),
    )?;
    require(
        prepared.raw == raw
            && matches_recipe_pass(tx, deployment, &prepared.intent, &recipe, Some(&required))?
            && check(
                tx,
                &deployment.namespace,
                &active,
                &prepared.intent,
                exact,
                &recipe,
            )?,
    )?;
    let (trigger, admission) = catalog_evaluation(
        tx,
        deployment,
        exact,
        &prepared,
        prior_revision,
        Some(&required.1),
    )?;
    let checked = checks
        .into_iter()
        .find(|check| check.evaluation_commit.as_str() == evaluation_commit)
        .ok_or(CommandError::Format)?;
    Ok((checked, trigger, admission))
}

#[cfg(target_os = "linux")]
fn catalog_evaluation(
    tx: &Connection,
    deployment: &Deployment,
    exact: &ExactCaptureRequest,
    prepared: &OrderedSubmission,
    expected_revision: i64,
    required_pass: Option<&OrderedCapturePass>,
) -> Result<(String, OrderedSensorRequest)> {
    let mut query = tx.prepare(
        "SELECT e.trigger_key, e.evaluation_id
         FROM trigger_evaluation e
         JOIN trigger_evaluation_request q USING (trigger_key, evaluation_id)
         JOIN trigger_logical_run r USING (trigger_key, request_key)
         WHERE r.run_id = ?1 AND q.request_key = ?2
           AND substr(e.trigger_key, 1, length(?3)) = ?3 LIMIT 2",
    )?;
    let mut rows = query.query(params![
        prepared.invocation.id.run,
        prepared.intent.operation(),
        SENSOR_TRIGGER_PREFIX
    ])?;
    let row = rows.next()?.ok_or(CommandError::Format)?;
    let trigger: String = row.get(0)?;
    let evaluation_id: String = row.get(1)?;
    require(rows.next()?.is_none())?;
    let retained = read_evaluation(tx, &trigger, &evaluation_id)?.ok_or(CommandError::Format)?;
    let cursor: Cursor =
        serde_json::from_slice(&retained.next_cursor).map_err(|_| CommandError::Format)?;
    require(retained.expected_revision == expected_revision)?;
    let evaluation = Evaluation::new(
        deployment,
        &OrderedCaptureWake {
            trigger: &trigger,
            expected_revision: retained.expected_revision,
            source_cut: cursor.cut,
            daily: None,
            required_pass,
        },
        exact,
        prepared,
    )?;
    require(retained == evaluation.record)?;
    let Some(OrderedSensorDecision::Admit(admission, None)) =
        evaluation.resolve(tx, &deployment.namespace, prepared)?
    else {
        return Err(CommandError::Format);
    };
    Ok((trigger, admission))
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
        self.write(|tx, deployment| {
            let (exact, writes, scope) = (load.exact, load.writes, load.scope);
            let Some((pass, checked)) = approved_pass(tx, deployment, &load, wake)? else {
                return Ok(None);
            };
            let prepared = prepare(tx, &deployment.namespace, load, pass)?;
            let evaluation = Evaluation::new(deployment, wake, exact, &prepared)?;
            if let Some(retained) = evaluation.resolve(tx, &deployment.namespace, &prepared)? {
                #[cfg(target_os = "linux")]
                if prepared.recipe.pass.is_some() {
                    require(verify_recipe_pass(tx, deployment, &prepared.intent, &prepared.recipe)?)?;
                }
                return Ok(Some(retained));
            }
            evaluation.check_cursor(tx)?;
            let active = binding(tx, scope)?.ok_or(Rejection::Conflict)?;
            // A checked scope keeps its original trigger. The second exact
            // PASS scope may use a distinct trigger with its own revision 1.
            if checked && (wake.daily.is_some() || tx.query_row(
                "SELECT EXISTS (SELECT 1 FROM trigger_evaluation
                 WHERE substr(trigger_key, 1, length(?1)) = ?1 AND trigger_key <> ?2
                   AND ((SELECT count(*) FROM ordered_capture_scope) = 1
                        OR (revision = 1 AND json_extract(CAST(cursor AS TEXT), '$.scope') IS ?3)))",
                params![SENSOR_TRIGGER_PREFIX, wake.trigger, evaluation.cursor.scope],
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
            let Some(first) = page.selection.batches().first() else {
                return Ok(None);
            };
            if !page.gaps.is_empty() || !matches!(first.batch.materializations.as_slice(), [input] if prepared.intent.inputs() == [input.id.clone()]) {
                return Ok(None);
            }
            #[cfg(target_os = "linux")]
            if let Some(pass) = wake.required_pass
                && !super::super::materialization::version_check_gate::capture_passes(
                    tx, deployment, &first.batch, &pass.slot, &pass.evaluation_commit,
                )?
            {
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
                    Self::prepare_ordered_sensor_submission(
                        &prepared.invocation, writes, prepared.pin(),
                    )?(tx, deployment)?;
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
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        let exact = load.exact;
        let Some((pass, _)) = approved_pass(&tx, &self.deployment, &load, wake)? else {
            return Ok(None);
        };
        let prepared = prepare(&tx, &self.deployment.namespace, load, pass)?;
        let evaluation = Evaluation::new(&self.deployment, wake, exact, &prepared)?;
        let retained = evaluation.resolve(&tx, &self.deployment.namespace, &prepared)?;
        #[cfg(target_os = "linux")]
        if retained.is_some() && prepared.recipe.pass.is_some() {
            require(verify_recipe_pass(
                &tx,
                &self.deployment,
                &prepared.intent,
                &prepared.recipe,
            )?)?;
        }
        tx.commit()?;
        Ok(retained)
    }
}
