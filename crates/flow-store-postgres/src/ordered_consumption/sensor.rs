//! Owner-driven wake for the fixed local orders merge. Acknowledgement here
//! means the exact declaration is durable; only the existing claim can dispatch.

use super::*;
use flow_model::{
    identity::blob_digest,
    native_selection::CaptureSelectionRequest,
    native_task::{MAX_CAPTURE_BATCH_PAGE, STOCK_ORDERS_STREAM},
};
use postgres::error::SqlState;
use std::{collections::BTreeMap, num::NonZeroU64};

pub(crate) const MERGE_SENSOR_TRIGGER_PREFIX: &str = "ordered-merge-sensor-v1:";
const REQUEST_PREFIX: &str = "ordered-merge-input-v1:";

pub(crate) fn is_merge_sensor_trigger(trigger: &str) -> bool {
    trigger.starts_with(MERGE_SENSOR_TRIGGER_PREFIX)
}

pub(crate) fn is_merge_sensor_request(request: &TriggerRequest) -> bool {
    request.key.starts_with(REQUEST_PREFIX)
        || request.payload.starts_with(REQUEST_PREFIX.as_bytes())
}

fn request_key(operation: &str) -> String {
    format!("{REQUEST_PREFIX}{operation}")
}

pub struct MergeSensorWake<'a> {
    pub target_incarnation: &'a str,
    pub initial: InitialBoundary<'a>,
    pub policy: &'a str,
    pub cut: i64,
    pub expected_revision: i64,
    pub schema: &'a str,
    pub reader: &'a str,
}

#[derive(Serialize)]
pub struct MergeSensorResult {
    pub evaluation: String,
    pub revision: i64,
    pub replayed: bool,
    pub awaiting_confirmation: bool,
    pub continuation: Option<i64>,
    pub request: Option<MergeSensorHandoff>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MergeSensorHandoff {
    invocation: InvocationId,
    capture_revision: i64,
    producer_commit: String,
    prior_commit: Option<String>,
    materialization: String,
    operation: String,
    recipe_digest: String,
}

#[derive(PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Origin {
    scope: String,
    initial: Pin,
    cut: i64,
    cut_commit: String,
    policy: String,
    schema: String,
    reader: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    origin: Origin,
    awaiting_confirmation: bool,
    incomplete: bool,
    frontier: Frontier,
}

/// The exact source prefix whose nonempty applications all have durable
/// confirmation in this scope. Empty coverage advances only `through`.
#[derive(Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Frontier {
    through: Option<Pin>,
    prior: Option<Pin>,
}

impl Frontier {
    fn revision(&self) -> i64 {
        self.through.as_ref().map_or(0, |pin| pin.0)
    }

    fn advance(&mut self, tx: &mut Transaction<'_>, revision: i64) -> Result<(), Error> {
        validate(revision >= self.revision())?;
        if revision > self.revision() {
            self.through = Some(Pin(revision, accepted_cut_commit(tx, revision)?));
        }
        Ok(())
    }
}

struct PageDecision {
    request: Option<MergeSensorHandoff>,
    awaiting_confirmation: bool,
    incomplete: bool,
}

fn accepted_cut_commit(tx: &mut Transaction<'_>, revision: i64) -> Result<String, Error> {
    Ok(tx
        .query_opt(
            "SELECT c.commit_id FROM flow_native_v1.source_capture c
         JOIN flow_native_v1.acceptance a USING (commit_id)
         WHERE c.source = $1 AND c.revision = $2 AND a.succeeded AND a.captured
             AND a.bundled = (c.batch_digest IS NOT NULL)",
            &[&STOCK_ORDERS_STREAM, &revision],
        )?
        .ok_or(Rejection::Stale)?
        .try_get(0)?)
}

fn check_frontier(tx: &mut Transaction<'_>, cursor: &Cursor) -> Result<(), Error> {
    let Frontier { through, prior } = &cursor.frontier;
    let revision = cursor.frontier.revision();
    let initial = cursor.origin.initial.0;
    validate(
        (0..=cursor.origin.cut).contains(&revision)
            && accepted_cut_commit(tx, cursor.origin.cut)? == cursor.origin.cut_commit
            && (!cursor.incomplete
                || (revision < cursor.origin.cut && !cursor.awaiting_confirmation))
            && if let Some(prior) = prior {
                (initial..=revision).contains(&prior.0)
                    && (prior.0 != initial || prior == &cursor.origin.initial)
            } else {
                revision < initial
            },
    )?;
    for pin in through.iter().chain(prior) {
        validate(pin.0 > 0 && accepted_cut_commit(tx, pin.0)? == pin.1)?;
    }
    Ok(())
}

fn encode(value: &impl Serialize) -> Result<Vec<u8>, Error> {
    serde_json::to_vec(value).map_err(|_| Error::Invariant)
}

fn decode<T: serde::de::DeserializeOwned + Serialize>(bytes: &[u8]) -> Result<T, Error> {
    let value = serde_json::from_slice(bytes).map_err(|_| Error::Invariant)?;
    validate(encode(&value)? == bytes)?;
    Ok(value)
}

fn trigger(scope: &ConsumptionScope) -> String {
    format!("{MERGE_SENSOR_TRIGGER_PREFIX}{}", scope.digest())
}

fn evaluation_id(deployment: &Deployment, trigger: &str, expected_revision: i64) -> String {
    blob_digest(
        format!(
            "rustflow/ordered-merge-sensor-evaluation/v1\0{}\0{}\0{trigger}\0{expected_revision}",
            deployment.namespace, deployment.incarnation
        )
        .as_bytes(),
    )
}

fn merge_definition(policy: &str) -> String {
    blob_digest(format!("rustflow/normalized-orders-inbox-definition/v1\0{policy}").as_bytes())
}

fn merge_invocation(incarnation: &str, revision: i64) -> InvocationId {
    InvocationId {
        run: LOCAL_ORDERS_MERGE.into(),
        revision: blob_digest(incarnation.as_bytes()),
        task: format!("orders-{revision}"),
    }
}

fn merge_writes(namespace: &str) -> Result<WriteSet, Error> {
    WriteSet::new(
        StableKey::new(namespace).map_err(Error::Selection)?,
        &[WriteScope::Resource(
            StableKey::new(LOCAL_ORDERS_MERGE).map_err(Error::Selection)?,
        )],
    )
    .map_err(Error::Selection)
}

impl PostgresTasks {
    /// One consistent page of accepted revisions and one atomic trigger
    /// decision. The retained frontier excludes unconfirmed inputs.
    pub fn wake_local_merge_sensor(
        &self,
        wake: &MergeSensorWake<'_>,
    ) -> Result<MergeSensorResult, Error> {
        let namespace = &self.deployment.namespace;
        validate(
            local_orders_source(namespace, STOCK_ORDERS_STREAM)
                && (0..i64::MAX).contains(&wake.expected_revision)
                && wake.cut > 0
                && valid_digest(wake.policy)
                && valid_digest(wake.schema)
                && valid_digest(wake.reader),
        )?;
        let scope = ConsumptionScope::new(
            namespace,
            LOCAL_ORDERS_MERGE,
            LOCAL_ORDERS_MERGE,
            wake.target_incarnation,
            NonZeroU64::MIN,
        )
        .map_err(Error::Selection)?;
        // A concurrent identical wake can have committed while the first
        // snapshot waited on its trigger row. Retry only that serialization error.
        match self.merge_sensor_transaction(wake, &scope) {
            Err(Error::Database(error))
                if error.code() == Some(&SqlState::T_R_SERIALIZATION_FAILURE) =>
            {
                self.merge_sensor_transaction(wake, &scope)
            }
            result => result,
        }
    }

    fn merge_sensor_transaction(
        &self,
        wake: &MergeSensorWake<'_>,
        scope: &ConsumptionScope,
    ) -> Result<MergeSensorResult, Error> {
        let mut client = self.client.borrow_mut();
        let mut tx = client
            .build_transaction()
            .isolation_level(IsolationLevel::RepeatableRead)
            .start()?;
        tx.batch_execute(WRITE_SETTINGS)?;
        lock_active_deployment(&mut tx, &self.deployment)?;
        let result = self.evaluate_merge_sensor(&mut tx, scope, wake)?;
        tx.commit()?;
        Ok(result)
    }

    fn evaluate_merge_sensor(
        &self,
        tx: &mut Transaction<'_>,
        scope: &ConsumptionScope,
        wake: &MergeSensorWake<'_>,
    ) -> Result<MergeSensorResult, Error> {
        let trigger = trigger(scope);
        let active = binding(tx, scope)?.ok_or(Rejection::Conflict)?;
        validate(
            active.acceptance == AcceptancePolicy::StrictPerBatch
                && active.source == STOCK_ORDERS_STREAM
                && active.policy == wake.policy
                && active.initial.get() == wake.initial
                && wake.cut >= wake.initial.revision,
        )?;
        let origin = Origin {
            scope: scope.digest(),
            initial: wake.initial.into(),
            cut: wake.cut,
            cut_commit: accepted_cut_commit(tx, wake.cut)?,
            policy: wake.policy.into(),
            schema: wake.schema.into(),
            reader: wake.reader.into(),
        };
        let evaluation = evaluation_id(&self.deployment, &trigger, wake.expected_revision);
        tx.execute(
            "INSERT INTO flow_native_v1.trigger_head (trigger_key) VALUES ($1) ON CONFLICT DO NOTHING",
            &[&trigger],
        )?;
        let current: i64 = tx.query_one(
            "SELECT revision FROM flow_native_v1.trigger_head WHERE trigger_key = $1 FOR NO KEY UPDATE",
            &[&trigger],
        )?.try_get(0)?;
        let revision = wake.expected_revision + 1;
        if let Some(retained) = trigger::read_evaluation(tx, &trigger, &evaluation)? {
            let cursor: Cursor = decode(&retained.next_cursor)?;
            if cursor.origin != origin
                || retained.expected_revision != wake.expected_revision
                || current < revision
            {
                return Err(Rejection::Conflict.into());
            }
            let request = retained_handoff(tx, &self.deployment, scope, &retained, &cursor)?;
            return Ok(MergeSensorResult {
                evaluation,
                revision,
                replayed: true,
                awaiting_confirmation: cursor.awaiting_confirmation,
                continuation: cursor.incomplete.then(|| cursor.frontier.revision()),
                request,
            });
        }
        if current != wake.expected_revision {
            return Err(Rejection::Stale.into());
        }
        let mut frontier = if current > 0 {
            let row = tx.query_one(
                "SELECT cursor FROM flow_native_v1.trigger_evaluation WHERE trigger_key = $1 AND revision = $2",
                &[&trigger, &current],
            )?;
            let prior: Cursor = decode(row.try_get(0)?)?;
            validate(
                prior.origin.scope == origin.scope
                    && prior.origin.initial == origin.initial
                    && prior.origin.policy == origin.policy
                    && prior.origin.cut <= origin.cut
                    && (!prior.incomplete
                        || (prior.origin.cut == origin.cut
                            && prior.origin.cut_commit == origin.cut_commit)),
            )?;
            check_frontier(tx, &prior)?;
            prior.frontier
        } else {
            Frontier::default()
        };
        let PageDecision {
            request,
            awaiting_confirmation,
            incomplete,
        } = self.select_merge_handoff(tx, scope, wake, &trigger, &mut frontier)?;
        let continuation = incomplete.then(|| frontier.revision());
        let requests = request
            .as_ref()
            .map(|handoff| {
                let mut payload = REQUEST_PREFIX.as_bytes().to_vec();
                payload.extend(encode(handoff)?);
                Ok::<_, Error>(TriggerRequest {
                    key: request_key(&handoff.operation),
                    payload,
                })
            })
            .transpose()?
            .into_iter()
            .collect();
        let record = TriggerEvaluation {
            trigger,
            id: evaluation.clone(),
            expected_revision: wake.expected_revision,
            next_cursor: encode(&Cursor {
                origin,
                awaiting_confirmation,
                incomplete,
                frontier,
            })?,
            requests,
        };
        validate(record.validated_next_revision() == Some(revision))?;
        trigger::record_evaluation(tx, &record, revision)?;
        if let Some(handoff) = &request
            && trigger_delivery::mark_delivered(
                tx,
                &record.trigger,
                &request_key(&handoff.operation),
            )? != 1
        {
            return Err(Error::Invariant);
        }
        Ok(MergeSensorResult {
            evaluation,
            revision,
            replayed: false,
            awaiting_confirmation,
            continuation,
            request,
        })
    }

    fn select_merge_handoff(
        &self,
        tx: &mut Transaction<'_>,
        scope: &ConsumptionScope,
        wake: &MergeSensorWake<'_>,
        trigger: &str,
        frontier: &mut Frontier,
    ) -> Result<PageDecision, Error> {
        let namespace = &self.deployment.namespace;
        let after = frontier.revision();
        let end = wake
            .cut
            .min(after.saturating_add(i64::from(MAX_CAPTURE_BATCH_PAGE)));
        let order = AuthorizedOrder {
            namespace,
            scope,
            source: STOCK_ORDERS_STREAM,
            policy: wake.policy,
            cut: end,
            initial: Some(wake.initial),
            acceptance: AcceptancePolicy::StrictPerBatch,
            on_unsatisfied: UnsatisfiedAction::WaitForRepair,
        };
        let (page, confirmed) = Self::read_order_range(tx, &order, after)?;
        for batch in &page.batches {
            let [input] = batch.materializations.as_slice() else {
                return Err(Error::Invariant);
            };
            let first = batch_boundary(batch)?;
            if frontier.prior.is_none() {
                validate(first == wake.initial)?;
            }
            if confirmed.contains_key(&input.id) {
                frontier.prior = Some(first.into());
                continue;
            }
            frontier.advance(tx, first.revision - 1)?;
            validate(batch.capture.schema == wake.schema)?;
            let operation = scope
                .application_digest(&input.id)
                .map_err(Error::Selection)?;
            let invocation = merge_invocation(wake.target_incarnation, first.revision);
            let handed_off = tx.query_opt(
                "SELECT pending FROM flow_native_v1.trigger_request_intent WHERE trigger_key = $1 AND request_key = $2",
                &[&trigger, &request_key(&operation)],
            )?.map(|row| row.try_get::<_, bool>(0)).transpose()?;
            validate(handed_off != Some(true))?;
            if handed_off.is_some()
                || read_invocation(tx, &invocation, false)?
                    .is_some_and(|stored| stored.state != "ready" || stored.epoch != 0)
            {
                // The oldest input already has its original handoff. A later
                // capture cannot replace it or progress around its unresolved effect.
                return Ok(PageDecision {
                    request: None,
                    awaiting_confirmation: true,
                    incomplete: false,
                });
            }
            let boundary = frontier
                .prior
                .as_ref()
                .map(Pin::get)
                .map_or(OrderedCaptureBoundary::Initial, |prior| {
                    OrderedCaptureBoundary::After(CaptureOrderSuffix { prior, first })
                });
            let exact = ExactCaptureRequest::from_request(&CaptureSelectionRequest {
                consumer: LOCAL_ORDERS_MERGE,
                target: LOCAL_ORDERS_MERGE,
                target_incarnation: wake.target_incarnation,
                generation: NonZeroU64::MIN,
                policy: wake.policy,
                source: STOCK_ORDERS_STREAM,
                cut: first.revision,
                after: first.revision - 1,
                limit: 1,
                readers: &BTreeMap::from([(wake.schema.to_owned(), wake.reader.to_owned())]),
                exact_inputs: Some(std::slice::from_ref(&input.id)),
            })
            .map_err(Error::Selection)?;
            let recipe_digest = blob_digest(Recipe::new(&exact, &boundary)?.encode()?.as_bytes());
            validate(Self::submit_ordered_at(
                tx,
                namespace,
                Declaration {
                    id: invocation.clone(),
                    definition: merge_definition(wake.policy),
                    scope,
                    exact: &exact,
                    boundary,
                    writes: &merge_writes(namespace)?,
                    acceptance: AcceptancePolicy::StrictPerBatch,
                    placed: false,
                },
            )?)?;
            return Ok(PageDecision {
                request: Some(MergeSensorHandoff {
                    invocation,
                    capture_revision: first.revision,
                    producer_commit: batch.commit.clone(),
                    prior_commit: frontier.prior.as_ref().map(|pin| pin.1.clone()),
                    materialization: input.id.clone(),
                    operation,
                    recipe_digest,
                }),
                awaiting_confirmation: false,
                incomplete: false,
            });
        }
        validate(end < wake.initial.revision || frontier.prior.is_some())?;
        frontier.advance(tx, end)?;
        Ok(PageDecision {
            request: None,
            awaiting_confirmation: false,
            incomplete: end < wake.cut,
        })
    }

    /// Authenticate the exact retained handoff before a sensor-selected
    /// operation uses the normal protected status, claim, or reconciliation path.
    pub fn require_local_merge_sensor(
        &self,
        pins: &OrderedConsumptionPins<'_>,
        evaluation: &str,
    ) -> Result<(), Error> {
        validate(pins.deployment == &self.deployment && valid_digest(evaluation))?;
        self.inspect(|tx| {
            require_active_snapshot(tx)?;
            let scope = pins.scope;
            let record = trigger::read_evaluation(tx, &trigger(scope), evaluation)?
                .ok_or(Rejection::Stale)?;
            let cursor = decode(&record.next_cursor)?;
            let handoff = retained_handoff(tx, &self.deployment, scope, &record, &cursor)?
                .ok_or(Rejection::Conflict)?;
            let recipe = Recipe::new(pins.exact, &pins.boundary)?.encode()?;
            validate(
                &handoff.invocation == pins.id
                    && handoff.producer_commit == pins.first.commit
                    && handoff.capture_revision == pins.first.revision
                    && handoff.recipe_digest == blob_digest(recipe.as_bytes())
                    && *pins.definition == merge_definition(&cursor.origin.policy)
                    && *pins.writes == merge_writes(&self.deployment.namespace)?,
            )
        })
    }
}

fn batch_boundary(batch: &AcceptedCaptureBatch) -> Result<InitialBoundary<'_>, Error> {
    Ok(InitialBoundary {
        revision: batch.capture.revision().ok_or(Error::Invariant)?,
        commit: &batch.commit,
    })
}

fn retained_handoff(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    scope: &ConsumptionScope,
    record: &TriggerEvaluation,
    cursor: &Cursor,
) -> Result<Option<MergeSensorHandoff>, Error> {
    let origin = &cursor.origin;
    check_frontier(tx, cursor)?;
    validate(
        scope.target() == LOCAL_ORDERS_MERGE
            && scope.consumer() == LOCAL_ORDERS_MERGE
            && origin.scope == scope.digest()
            && record.trigger == trigger(scope)
            && record.id == evaluation_id(deployment, &record.trigger, record.expected_revision)
            && record.validated_next_revision().is_some(),
    )?;
    let [request] = record.requests.as_slice() else {
        validate(record.requests.is_empty())?;
        return Ok(None);
    };
    let handoff: MergeSensorHandoff = decode(
        request
            .payload
            .strip_prefix(REQUEST_PREFIX.as_bytes())
            .ok_or(Error::Invariant)?,
    )?;
    let (recipe_scope, raw) = read_recipe(tx, &handoff.invocation)?.ok_or(Error::Invariant)?;
    let (format, recipe): (String, Recipe) =
        serde_json::from_str(&raw).map_err(|_| Error::Invariant)?;
    let exact = ExactCaptureRequest::parse_retained(&recipe.exact).map_err(Error::Selection)?;
    let selection = exact.as_request();
    let first = InitialBoundary {
        revision: handoff.capture_revision,
        commit: &handoff.producer_commit,
    };
    let boundary =
        recipe
            .edge
            .as_ref()
            .map_or(OrderedCaptureBoundary::Initial, |(prior, first)| {
                OrderedCaptureBoundary::After(CaptureOrderSuffix {
                    prior: prior.get(),
                    first: first.get(),
                })
            });
    let pending: bool = tx.query_one(
        "SELECT pending FROM flow_native_v1.trigger_request_intent WHERE trigger_key = $1 AND request_key = $2",
        &[&record.trigger, &request.key],
    )?.try_get(0)?;
    validate(
        !cursor.awaiting_confirmation
            && !cursor.incomplete
            && first.revision.checked_sub(1) == Some(cursor.frontier.revision())
            && handoff.prior_commit.as_deref()
                == cursor.frontier.prior.as_ref().map(|pin| pin.1.as_str())
            && !pending
            && trigger_delivery::run_id(tx, &record.trigger, &request.key)?.is_none()
            && recipe_scope == origin.scope
            && format == FORMAT
            && recipe.encode()? == raw
            && handoff.recipe_digest == blob_digest(raw.as_bytes())
            && handoff.invocation == merge_invocation(selection.target_incarnation, first.revision)
            && request.key == request_key(&handoff.operation)
            && handoff.operation
                == scope
                    .application_digest(&handoff.materialization)
                    .map_err(Error::Selection)?
            && selection.cut == first.revision
            && selection.cut <= origin.cut
            && selection.policy == origin.policy
            && selection.readers.get(&origin.schema) == Some(&origin.reader)
            && selection.exact_inputs == Some(std::slice::from_ref(&handoff.materialization))
            && handoff.prior_commit.as_deref()
                == recipe.edge.as_ref().map(|(prior, _)| prior.1.as_str()),
    )?;
    let Some((_, batch)) = PostgresTasks::match_ordered_declaration(
        tx,
        &OrderedConsumptionPins {
            deployment,
            id: &handoff.invocation,
            definition: &merge_definition(&origin.policy),
            scope,
            exact: &exact,
            boundary,
            first,
            writes: &merge_writes(&deployment.namespace)?,
        },
    )?
    else {
        return Err(Error::Invariant);
    };
    validate(batch.capture.schema == origin.schema)?;
    Ok(Some(handoff))
}
