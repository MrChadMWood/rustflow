//! Sensor evaluation (AU-05): a sensor is an automation whose evaluations
//! are runs of its one-task evaluator flow. The evaluator body reads the
//! sensor's cursor and returns requests and a new cursor (an
//! [`Evaluation`]); the completion transaction that accepts the body's
//! result applies it.
//!
//! - [`evaluate`] is the sensor's arm of the evaluation `match`: when the
//!   sensor is due and its latest evaluation has finished, it starts the
//!   next one, `NAME:eval-N`, as a request of the evaluator flow whose run
//!   context carries the cursor and its revision. At most one evaluation is
//!   outstanding. A failed, cancelled or never-dispatched evaluator run is
//!   recorded `failed` and leaves the cursor.
//! - [`accept`] runs inside [`Engine::complete`] after the outcome is
//!   accepted, under the automation's row lock (lock order: invocation and
//!   attempt, then the automation row, then its request rows in key order).
//!   It compares the cursor revision the evaluation read with the row's:
//!   equal, its new requests, its evaluation row and its cursor are written
//!   with the outcome; different, `cursor_superseded` and nothing applied.
//!   A key already requested with the same flow and payload is a replay; a
//!   different flow or payload under one key refuses the whole evaluation
//!   (`request_conflict`) and the cursor does not move.
//!
//! - [`Engine::evaluate_sensor`] (`rflow sensors evaluate NAME`) starts
//!   one evaluation as if the sensor were due, through the same `evaluate`
//!   under the same row lock and fences, marked `manual` with the actor
//!   and the time in its context and in its evaluation row. It leaves the
//!   next due time as it was, and is refused while an evaluation is
//!   outstanding, the sensor is paused or retired, or its evaluator flow
//!   cannot run.
//!
//! The evaluator kind is general: AU-11's recovery evaluators reuse this
//! path with their own [`crate::Evaluator`] kind and result words.
//!
//! See "Sensors" in this crate's `ARCHITECTURE.md`.

use super::admit::{self, Member, OnFailure, Order, Policy, Standing};
use super::schedule::{FAILURE_RETRY_MS, TARGET_RETRY_MS};
use crate::envelope::{
    CURSOR_BYTES, EVALUATION_DOMAINS, EVALUATION_MEMBERSHIP_KEYS, EVALUATION_REQUESTS,
};
use crate::project::{canonical, duration_ms, refusal, stored_values};
use crate::*;
use serde_json::{Value as Json, json};

/// A sensor's default `every`: how long after an evaluation starts the
/// next may start.
pub const DEFAULT_EVERY_MS: i64 = 60_000;
/// The shortest `every`, as for a schedule: a `--once` worker exits when
/// nothing is due, so an evaluation cycle never keeps it busy on its own.
pub const MIN_EVERY_MS: i64 = 60_000;
/// The key prefix of a sensor's evaluator requests: `eval-N`. A request a
/// sensor body returns may not use it.
pub const EVALUATOR_KEY_PREFIX: &str = "eval-";
/// Longest key of a requested run (`automation_request.key`).
pub const REQUEST_KEY_BYTES: usize = 64;
/// Keys listed in one evaluation's explanation, at most; the counts are
/// always complete.
const EXPLAINED_KEYS: usize = 32;

/// `rflow run` or `deploy submit` of an evaluator flow: only its automation
/// starts its runs.
pub const FLOW_IS_EVALUATOR: &str = "FLOW_IS_EVALUATOR";
/// No sensor of that name.
pub const SENSOR_NOT_FOUND: &str = "SENSOR_NOT_FOUND";
/// A sensor operation on a retired sensor, or a cursor the bound refuses.
pub const SENSOR_REFUSED: &str = "SENSOR_REFUSED";

/// The key of evaluation `n`.
pub fn evaluator_key(n: i64) -> String {
    format!("{EVALUATOR_KEY_PREFIX}{n}")
}

/// Whether `key` is an evaluator key (`eval-` and decimal digits).
pub fn is_evaluator_key(key: &str) -> bool {
    key.strip_prefix(EVALUATOR_KEY_PREFIX)
        .is_some_and(|digits| !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()))
}

/// The run id of evaluation `n` of sensor `name`.
pub fn evaluator_run(name: &str, n: i64) -> String {
    format!("{name}:{}", evaluator_key(n))
}

/// A sensor's `every` in milliseconds, from the document project apply
/// stores (`every`, default one minute).
pub fn every_ms(document: &str) -> std::result::Result<i64, String> {
    let values = stored_values(document).ok_or("the definition is not a value document")?;
    match values
        .iter()
        .find(|value| value.path == "every")
        .map(|value| &value.value)
    {
        None | Some(Json::Null) => Ok(DEFAULT_EVERY_MS),
        Some(Json::String(text)) => duration_ms(text)
            .flatten()
            .filter(|ms| *ms >= MIN_EVERY_MS)
            .ok_or_else(|| "every must be a duration of at least 1m".to_owned()),
        Some(_) => Err("every must be a duration".to_owned()),
    }
}

/// The run context of evaluation `n`: the cursor it reads and the cursor's
/// revision, which acceptance compares.
pub fn evaluator_context(name: &str, n: i64, cursor: Option<&str>, revision: i64) -> String {
    manual_evaluator_context(name, n, cursor, revision, None)
}

/// The run context of evaluation `n`, with `manual` (`{actor, at_ms}`) when
/// an operator started it (`rflow sensors evaluate NAME`).
fn manual_evaluator_context(
    name: &str,
    n: i64,
    cursor: Option<&str>,
    revision: i64,
    manual: Option<&Json>,
) -> String {
    let cursor = cursor
        .and_then(|cursor| serde_json::from_str::<Json>(cursor).ok())
        .unwrap_or(Json::Null);
    let mut document = json!({
        "automation": name,
        "kind": "sensor",
        "key": evaluator_key(n),
        "cursor": cursor,
        "cursor_revision": revision,
    });
    if let Some(manual) = manual {
        document[MANUAL] = manual.clone();
    }
    // A name of at most 63 bytes, a cursor of at most CURSOR_BYTES and an
    // actor of at most MAX_ACTOR_BYTES.
    crate::context_document(&document).expect("an evaluator context is bounded")
}

/// The context and explanation field of a manual evaluation: `{actor,
/// at_ms}`.
pub const MANUAL: &str = "manual";

/// The `manual` field of an evaluator run's context, if an operator
/// started it.
fn manual_of(context: &str) -> Option<Json> {
    serde_json::from_str::<Json>(context)
        .ok()
        .and_then(|mut context| context.get_mut(MANUAL).map(Json::take))
        .filter(Json::is_object)
}

/// `explanation` with the evaluation's `manual` field, when it has one.
fn with_manual(mut explanation: Json, manual: Option<&Json>) -> Json {
    if let (Some(manual), Some(object)) = (manual, explanation.as_object_mut()) {
        object.insert(MANUAL.to_owned(), manual.clone());
    }
    explanation
}

/// The run context of a requested run: the sensor, the key, the
/// request's `params` and its partition selection (`partitions`, when it
/// names one). The evaluation number is not in it, so the same key, params
/// and selection in a later evaluation is the same payload (a replay).
pub fn request_context(
    name: &str,
    key: &str,
    params: &Json,
    partitions: Option<&Json>,
) -> std::result::Result<String, Diagnostic> {
    let mut document = json!({
        "automation": name,
        "kind": "sensor",
        "key": key,
        "params": params,
    });
    if let Some(partitions) = partitions {
        document[crate::partition::CONTEXT_FIELD] = partitions.clone();
    }
    crate::context_document(&document)
}

/// A request's selection as JSON: `Ok(None)` when it names none.
fn request_partitions(request: &EvaluationRequest) -> std::result::Result<Option<Json>, String> {
    let Some(text) = &request.partitions else {
        return Ok(None);
    };
    let value: Json = serde_json::from_str(text)
        .map_err(|_| format!("partitions of {} are not JSON", request.key))?;
    let parsed = flow_core::slices::Selections::parse(&value)
        .map_err(|error| format!("partitions of {}: {error}", request.key))?;
    if parsed.is_empty() {
        return Err(format!("partitions of {} select no domain", request.key));
    }
    let canonical_selection = parsed.to_json();
    if canonical(&canonical_selection) != *text {
        return Err(format!(
            "partitions of {} are not canonical (sorted domains, sorted unique keys)",
            request.key
        ));
    }
    Ok(Some(canonical_selection))
}

/// Why a returned request is refused, if it is.
fn request_problem(name: &str, request: &EvaluationRequest) -> Option<String> {
    let key = &request.key;
    if !valid_key(key) || key.len() > REQUEST_KEY_BYTES {
        return Some(format!(
            "key {key:?} is not a valid key of at most {REQUEST_KEY_BYTES} bytes"
        ));
    }
    if is_evaluator_key(key) {
        return Some(format!("key {key} is reserved for evaluator runs"));
    }
    if !valid_key(&request.flow) {
        return Some(format!("flow {:?} is not a valid flow name", request.flow));
    }
    let params: Json = match serde_json::from_str(&request.params) {
        Ok(params @ Json::Object(_)) => params,
        _ => return Some(format!("params of {key} are not a JSON object")),
    };
    if canonical(&params) != request.params {
        return Some(format!("params of {key} are not canonical JSON"));
    }
    let partitions = match request_partitions(request) {
        Ok(partitions) => partitions,
        Err(why) => return Some(why),
    };
    match request_context(name, key, &params, partitions.as_ref()) {
        Ok(context) if context.len() <= CONTEXT_BYTES => None,
        _ => Some(format!(
            "the run context of {key} exceeds {CONTEXT_BYTES} bytes"
        )),
    }
}

/// Why an evaluation's discoveries and retirements are refused before
/// any domain is read: too many domains, a key named twice or both
/// discovered and retired, an empty list.
fn membership_problems(evaluation: &Evaluation) -> Vec<String> {
    let mut out = Vec::new();
    let domains: std::collections::BTreeSet<&String> = evaluation
        .discoveries
        .keys()
        .chain(evaluation.retirements.keys())
        .collect();
    if domains.len() > EVALUATION_DOMAINS {
        out.push(format!(
            "membership of more than {EVALUATION_DOMAINS} partition domains"
        ));
    }
    for domain in domains {
        if !crate::partition::valid_domain_name(domain) {
            out.push(format!("{domain:?} is not a partition domain name"));
            continue;
        }
        let add = evaluation.discoveries.get(domain);
        let retire = evaluation.retirements.get(domain);
        if add.is_some_and(Vec::is_empty) || retire.is_some_and(Vec::is_empty) {
            out.push(format!("membership of {domain} lists no keys"));
        }
        let total = add.map_or(0, Vec::len) + retire.map_or(0, Vec::len);
        if total > EVALUATION_MEMBERSHIP_KEYS {
            out.push(format!(
                "membership of {domain} names more than {EVALUATION_MEMBERSHIP_KEYS} keys; \
                 discover the rest in the next evaluation (more=True)"
            ));
        }
    }
    out
}

fn listed(keys: &[String]) -> Json {
    json!(keys.iter().take(EXPLAINED_KEYS).collect::<Vec<_>>())
}

/// One sensor's step, ready to apply.
pub(crate) type Step = super::schedule::Step;

/// What the evaluator request of the latest evaluation shows.
enum Latest {
    /// Not dispatched yet, or its run is still running.
    Outstanding,
    /// Its run succeeded: acceptance recorded what it decided.
    Succeeded,
    /// Its run failed or was cancelled, or it was skipped.
    Ended(Json),
}

/// Evaluate the locked, due, active sensor `row` at `now_ms`. With
/// `manual` (`{actor, at_ms}`, [`Engine::evaluate_sensor`]) the sensor need
/// not be due: the evaluation it starts carries `manual`, the next due
/// time stays, and what a scheduled pass would wait on or record (an
/// outstanding evaluation, an evaluator flow that cannot run) refuses it.
pub(crate) fn evaluate<T: Tx>(
    tx: &mut T,
    row: &AutomationRow,
    now_ms: i64,
    items: u32,
    manual: Option<&Json>,
) -> Result<Step> {
    let name = row.name.as_str();
    let flow = row
        .flow
        .clone()
        .ok_or_else(|| StoreError::Corrupt(format!("sensor {name} without an evaluator flow")))?;
    // Outcomes of the sensor's finished requests (its evaluator runs and
    // the runs it requested), in the transaction that evaluates.
    let (mut mutations, _) = admit::track(tx, name, now_ms, items, None)?;
    let mut next = row.clone();
    next.last_evaluated_at_ms = Some(now_ms);
    let evaluation_row = |n: i64, result: EvaluationResult, explanation: Json, run| {
        Mutation::InsertEvaluation(AutomationEvaluationRow {
            automation: name.to_owned(),
            evaluation: n,
            at_ms: now_ms,
            result,
            revision_before: row.revision,
            revision_after: row.revision,
            requests: 0,
            cut: Some(canonical(
                &json!({"cursor_revision": row.revision, "at_ms": now_ms}),
            )),
            explanation: canonical(&explanation),
            run,
        })
    };
    let every = every_ms(&row.document);
    let wait_ms = every.as_ref().copied().unwrap_or(FAILURE_RETRY_MS);
    if let Some(run) = &row.evaluation_run {
        match latest(tx, name, row.evaluation, &mutations)? {
            Latest::Outstanding if manual.is_some() => {
                return Err(refusal(
                    SENSOR_REFUSED,
                    format!(
                        "evaluation {} of sensor {name} (run {run}) is still in flight; \
                         a worker holding tasks runs it, and another starts after it",
                        row.evaluation
                    ),
                ));
            }
            Latest::Outstanding => {
                next.due_at_ms = Some(now_ms + wait_ms);
                return Ok(finish(mutations, row, next, None, 0));
            }
            Latest::Succeeded => {}
            Latest::Ended(explanation) => {
                let result = EvaluationResult::Failed;
                if tx
                    .load_evaluations(name, Some(row.evaluation - 1), 1)?
                    .first()
                    .map(|e| e.evaluation)
                    != Some(row.evaluation)
                {
                    mutations.push(evaluation_row(
                        row.evaluation,
                        result,
                        explanation,
                        Some(run.clone()),
                    ));
                }
                next.last_result = Some(result);
            }
        }
        next.evaluation_run = None;
    }
    // A sensor that cannot be evaluated, or whose evaluator flow is retired
    // or missing, records why once and looks again later.
    let blocked = match &every {
        Err(why) => Some((
            EvaluationResult::Failed,
            json!({"failed": why}),
            FAILURE_RETRY_MS,
        )),
        Ok(_) => match tx.load_flow(&flow)? {
            None => Some((
                EvaluationResult::TargetMissing,
                json!({"target": flow}),
                TARGET_RETRY_MS,
            )),
            Some(stored) if stored.state == FlowState::Retired => Some((
                EvaluationResult::TargetRetired,
                json!({"target": flow}),
                TARGET_RETRY_MS,
            )),
            Some(_) => None,
        },
    };
    if let (Some((result, explanation, _)), Some(_)) = (&blocked, manual) {
        return Err(refusal(
            SENSOR_REFUSED,
            format!(
                "sensor {name} cannot be evaluated ({}): {explanation}",
                result.as_str()
            ),
        ));
    }
    if let Some((result, explanation, retry_ms)) = blocked {
        next.due_at_ms = Some(now_ms + retry_ms);
        if next.last_result != Some(result) {
            next.evaluation = row.evaluation + 1;
            mutations.push(evaluation_row(next.evaluation, result, explanation, None));
            next.last_result = Some(result);
        }
        return Ok(finish(mutations, row, next, Some(result), 0));
    }
    // Start evaluation N: a request of the evaluator flow, dispatched as
    // run NAME:eval-N, carrying the cursor and the revision it read.
    let n = next.evaluation + 1;
    let member = Member {
        key: evaluator_key(n),
        flow,
        context: manual_evaluator_context(name, n, row.cursor.as_deref(), row.revision, manual),
        ordinal: None,
        skip: None,
    };
    let policy = Policy {
        order: Order::Any,
        on_failure: OnFailure::Wait,
        batch: 1,
        max_outstanding: u32::MAX,
    };
    let admitted = admit::admit(
        name,
        n,
        now_ms,
        &policy,
        Standing::default(),
        [Ok::<_, ()>(member)],
    )
    .expect("one member admits");
    if tx.load_request(name, &evaluator_key(n))?.is_some() {
        return Err(
            StoreError::Corrupt(format!("sensor {name} evaluation {n} already requested")).into(),
        );
    }
    next.evaluation = n;
    next.evaluation_run = Some(evaluator_run(name, n));
    // A manual evaluation leaves the schedule's next due time as it was.
    if manual.is_none() {
        next.due_at_ms = Some(now_ms + wait_ms);
    }
    mutations.extend(admitted.requests.into_iter().map(Mutation::InsertRequest));
    Ok(finish(mutations, row, next, None, 1))
}

fn finish(
    mut mutations: Vec<Mutation>,
    row: &AutomationRow,
    next: AutomationRow,
    result: Option<EvaluationResult>,
    requested: u32,
) -> Step {
    mutations.push(Mutation::UpdateAutomation {
        expect_revision: row.revision,
        expect_evaluation: row.evaluation,
        row: next,
    });
    Step {
        mutations,
        result,
        requested,
    }
}

/// Where the evaluator request of evaluation `n` stands, with the outcome
/// [`admit::track`] may just have recorded in `tracked`.
fn latest<T: Tx>(tx: &mut T, name: &str, n: i64, tracked: &[Mutation]) -> Result<Latest> {
    let key = evaluator_key(n);
    let recorded = tracked.iter().find_map(|mutation| match mutation {
        Mutation::UpdateRequest {
            automation,
            key: updated,
            set,
            ..
        } if automation == name && *updated == key => set.outcome,
        _ => None,
    });
    let request = tx.load_request(name, &key)?;
    let manual = request
        .as_ref()
        .and_then(|request| manual_of(&request.context));
    let ended = |explanation: Json| Latest::Ended(with_manual(explanation, manual.as_ref()));
    let outcome = match (&request, recorded) {
        (_, Some(outcome)) => Some(outcome),
        (None, None) => {
            return Ok(ended(json!({"evaluator": key, "missing": true})));
        }
        (Some(request), None) if request.state == RequestState::Skipped => {
            return Ok(ended(json!({
                "evaluator": key,
                "skipped": request.reason.map(RequestReason::as_str),
            })));
        }
        (Some(request), None) => match (request.outcome, &request.run) {
            (Some(outcome), _) => Some(outcome),
            (None, Some(run)) => admit::run_outcome(tx, run, i64::MAX)?.map(|(outcome, _)| outcome),
            (None, None) => None,
        },
    };
    Ok(match outcome {
        None => Latest::Outstanding,
        Some(RunOutcome::Succeeded) => Latest::Succeeded,
        Some(outcome) => ended(json!({"evaluator": key, "outcome": outcome.as_str()})),
    })
}

/// Apply the evaluation of an accepted evaluator outcome, in the
/// completion transaction: the mutations to add to the accepted outcome's.
/// `run` is the completed task's run. A run that is not its sensor's
/// current evaluation (a superseded or foreign one) applies nothing.
pub(crate) fn accept<T: Tx>(
    tx: &mut T,
    run: &RunRow,
    evaluation: Option<&Evaluation>,
    now_ms: i64,
) -> Result<Vec<Mutation>> {
    let Some(context) = run
        .context
        .as_deref()
        .and_then(|context| serde_json::from_str::<Json>(context).ok())
    else {
        return Ok(Vec::new());
    };
    if context["kind"] != "sensor" || !context["key"].as_str().is_some_and(is_evaluator_key) {
        return Ok(Vec::new());
    }
    let Some(name) = context["automation"].as_str() else {
        return Ok(Vec::new());
    };
    // Lock order: after the invocation and attempt, the automation row.
    let Some(row) = tx.load_automation(name)? else {
        return Ok(Vec::new());
    };
    if row.kind != AutomationKind::Sensor
        || row.state.ended()
        || row.evaluation_run.as_deref() != Some(&run.run)
    {
        return Ok(Vec::new());
    }
    let n = row.evaluation;
    let read = context["cursor_revision"].as_i64();
    let manual = context.get(MANUAL).filter(|manual| manual.is_object());
    let mut next = row.clone();
    next.last_evaluated_at_ms = Some(now_ms);
    let cut = canonical(&json!({"cursor": row.cursor, "cursor_revision": row.revision}));
    let record =
        |next: &mut AutomationRow, result: EvaluationResult, explanation: Json, requests: i64| {
            next.last_result = Some(result);
            Mutation::InsertEvaluation(AutomationEvaluationRow {
                automation: name.to_owned(),
                evaluation: n,
                at_ms: now_ms,
                result,
                revision_before: row.revision,
                revision_after: next.revision,
                requests,
                cut: Some(cut.clone()),
                explanation: canonical(&with_manual(explanation, manual)),
                run: Some(run.run.clone()),
            })
        };
    let update = |next: AutomationRow| Mutation::UpdateAutomation {
        expect_revision: row.revision,
        expect_evaluation: row.evaluation,
        row: next,
    };
    if read != Some(row.revision) {
        // The cursor changed after the evaluation read it (an operator
        // reset): nothing it decided applies; the next evaluation reads the
        // new cursor at once.
        next.due_at_ms = Some(now_ms);
        let evaluation = record(
            &mut next,
            EvaluationResult::CursorSuperseded,
            json!({"read_revision": read, "revision": row.revision}),
            0,
        );
        return Ok(vec![evaluation, update(next)]);
    }
    let empty = Evaluation {
        cursor: row.cursor.clone(),
        ..Evaluation::default()
    };
    let evaluation = evaluation.unwrap_or(&empty);
    let mut problems: Vec<String> = evaluation
        .requests
        .iter()
        .filter_map(|request| request_problem(name, request))
        .collect();
    if evaluation.requests.len() > EVALUATION_REQUESTS {
        problems.push(format!("more than {EVALUATION_REQUESTS} requests"));
    }
    let cursor_ok = evaluation.cursor.as_ref().is_none_or(|cursor| {
        cursor.len() <= CURSOR_BYTES
            && serde_json::from_str::<Json>(cursor).is_ok_and(|value| canonical(&value) == *cursor)
    });
    if !cursor_ok {
        problems.push(format!(
            "the cursor is not canonical JSON of at most {CURSOR_BYTES} bytes"
        ));
    }
    if evaluation.recovery.is_some() {
        problems.push("a sensor returns requests, not a recovery action".to_owned());
    }
    problems.extend(membership_problems(evaluation));
    if !problems.is_empty() {
        let failed = record(
            &mut next,
            EvaluationResult::Failed,
            json!({"refused": problems.iter().take(EXPLAINED_KEYS).collect::<Vec<_>>()}),
            0,
        );
        return Ok(vec![failed, update(next)]);
    }
    // Requests in key order, one per key: the same key twice with the same
    // flow and params is one request; otherwise the evaluation conflicts.
    let mut requests: Vec<&EvaluationRequest> = evaluation.requests.iter().collect();
    requests.sort();
    requests.dedup();
    let mut conflicts: Vec<String> = requests
        .windows(2)
        .filter(|pair| pair[0].key == pair[1].key)
        .map(|pair| pair[0].key.clone())
        .collect();
    conflicts.dedup();
    let mut fresh: Vec<Member> = Vec::new();
    let mut replayed: Vec<String> = Vec::new();
    for request in requests {
        if conflicts.contains(&request.key) {
            continue;
        }
        let params: Json = serde_json::from_str(&request.params).expect("checked params");
        let partitions = request_partitions(request).expect("checked partitions");
        let context = request_context(name, &request.key, &params, partitions.as_ref())
            .expect("checked context");
        // Locks the request row, after the automation row, in key order.
        match tx.load_request(name, &request.key)? {
            Some(stored)
                if stored.flow == request.flow
                    && stored.payload_digest == admit::context_digest(&context) =>
            {
                replayed.push(request.key.clone());
            }
            Some(_) => conflicts.push(request.key.clone()),
            None => fresh.push(Member {
                key: request.key.clone(),
                flow: request.flow.clone(),
                context,
                ordinal: None,
                skip: None,
            }),
        }
    }
    if !conflicts.is_empty() {
        conflicts.sort();
        let refused = record(
            &mut next,
            EvaluationResult::RequestConflict,
            json!({"conflicts": listed(&conflicts), "conflict_count": conflicts.len()}),
            0,
        );
        return Ok(vec![refused, update(next)]);
    }
    // Membership (PT-08): each domain the evaluation discovers or retires
    // keys of, locked after the automation and request rows, in name order
    // (lock 9 is a leaf). Accepted with the requests and the cursor, or the
    // whole evaluation is refused and nothing is applied.
    let source = format!("sensor:{name}");
    let mut membership_mutations = Vec::new();
    let mut membership = serde_json::Map::new();
    let domains: std::collections::BTreeSet<&String> = evaluation
        .discoveries
        .keys()
        .chain(evaluation.retirements.keys())
        .collect();
    for domain in domains {
        let add = evaluation
            .discoveries
            .get(domain)
            .cloned()
            .unwrap_or_default();
        let retire = evaluation
            .retirements
            .get(domain)
            .cloned()
            .unwrap_or_default();
        let changed = match tx.load_partition_domain(domain)? {
            None => Err(format!("partition domain {domain} is not registered")),
            Some(stored) => match crate::partition_domains::membership_mutations(
                tx, &stored, &add, &retire, &source, None, now_ms,
            ) {
                Ok(changed) => Ok(changed),
                Err(Error::Invalid(found)) => Err(found
                    .iter()
                    .map(|d| format!("{}: {}", d.code, d.message))
                    .collect::<Vec<_>>()
                    .join("; ")),
                Err(error) => return Err(error),
            },
        };
        match changed {
            Ok((mutations, outcome)) => {
                membership_mutations.extend(mutations);
                let count = |keys: &[String]| json!({"count": keys.len(), "keys": listed(keys)});
                membership.insert(
                    domain.clone(),
                    json!({
                        "revision": outcome.domain.revision,
                        "added": count(&outcome.added),
                        "reintroduced": count(&outcome.reintroduced),
                        "retired": count(&outcome.retired),
                        "unchanged": outcome.unchanged.len(),
                    }),
                );
            }
            Err(why) => {
                let refused = record(
                    &mut next,
                    EvaluationResult::Failed,
                    json!({"refused": [format!("membership of {domain}: {why}")]}),
                    0,
                );
                return Ok(vec![refused, update(next)]);
            }
        }
    }
    let changed_membership = !membership_mutations.is_empty();
    let policy = Policy {
        order: Order::Any,
        on_failure: OnFailure::Wait,
        batch: EVALUATION_REQUESTS as u32,
        max_outstanding: u32::MAX,
    };
    let admitted = admit::admit(
        name,
        n,
        now_ms,
        &policy,
        Standing::default(),
        fresh.into_iter().map(Ok::<_, ()>),
    )
    .expect("members admit");
    let moved = evaluation.cursor != row.cursor;
    next.cursor = evaluation.cursor.clone();
    next.revision = row.revision + i64::from(moved);
    if evaluation.more {
        next.due_at_ms = Some(now_ms);
    }
    let keys: Vec<String> = admitted.requests.iter().map(|r| r.key.clone()).collect();
    let mut out = membership_mutations;
    // A scheduled evaluation that changes nothing records nothing; a manual
    // one is always recorded (`no_action`).
    if !keys.is_empty() || moved || changed_membership || manual.is_some() {
        let result = if !keys.is_empty() {
            EvaluationResult::Requested
        } else if moved || changed_membership {
            EvaluationResult::Advanced
        } else {
            EvaluationResult::NoAction
        };
        let mut explanation = json!({
            "requested": listed(&keys),
            "requested_count": keys.len(),
        });
        if !membership.is_empty() {
            explanation["membership"] = Json::Object(membership);
        }
        if !replayed.is_empty() {
            explanation["replayed"] = listed(&replayed);
            explanation["replayed_count"] = json!(replayed.len());
        }
        if evaluation.more {
            explanation["more"] = json!(true);
        }
        out.push(record(&mut next, result, explanation, keys.len() as i64));
    }
    out.extend(admitted.requests.into_iter().map(Mutation::InsertRequest));
    out.push(update(next));
    Ok(out)
}

impl<S: Store> Engine<S> {
    /// Change sensor `name` under its row lock: `change` gets the row and
    /// the database time and returns the row to store, or a refusal.
    fn change_sensor(
        &mut self,
        name: &str,
        change: impl FnOnce(&AutomationRow, i64) -> Result<AutomationRow>,
    ) -> Result<AutomationRow> {
        require(valid_key(name))?;
        let mut tx = self.store.begin(Intent::Write)?;
        let (deployment, now_ms) = tx.load_deployment()?;
        Self::active(&self.deployment, &deployment)?;
        let row = tx
            .load_automation(name)?
            .filter(|row| row.kind == AutomationKind::Sensor)
            .ok_or_else(|| refusal(SENSOR_NOT_FOUND, format!("no sensor is named {name}")))?;
        if row.state.ended() {
            return Err(refusal(
                SENSOR_REFUSED,
                format!("sensor {name} is {}", row.state.as_str()),
            ));
        }
        let mut changed = change(&row, now_ms)?;
        if changed == row {
            return Ok(row);
        }
        changed.changed_at_ms = now_ms;
        tx.apply(vec![Mutation::UpdateAutomation {
            expect_revision: row.revision,
            expect_evaluation: row.evaluation,
            row: changed.clone(),
        }])?;
        committed(tx)?;
        Ok(changed)
    }

    /// One manual evaluation of sensor `name` by `actor` (`rflow sensors
    /// evaluate NAME`): under the row lock, as if the sensor were due, it
    /// starts evaluation N (`NAME:eval-N`) through the scheduled path,
    /// marked `manual: {actor, at_ms}`. The evaluator run is dispatched and
    /// run by workers like any evaluation; its acceptance records the
    /// evaluation, requests its runs and moves the cursor. The next due
    /// time is unchanged. Refused (`SENSOR_REFUSED`) when the sensor is
    /// paused or retired, an evaluation is outstanding, or the evaluator
    /// flow cannot run. Returns the row it stored.
    pub fn evaluate_sensor(&mut self, name: &str, actor: &str) -> Result<AutomationRow> {
        require(valid_key(name))?;
        if !crate::protect::valid_actor(actor) {
            return Err(refusal(
                SENSOR_REFUSED,
                format!(
                    "the actor is a name without spaces or control characters, at most {} bytes",
                    crate::protect::MAX_ACTOR_BYTES
                ),
            ));
        }
        let mut tx = self.store.begin(Intent::Write)?;
        let (deployment, now_ms) = tx.load_deployment()?;
        Self::active(&self.deployment, &deployment)?;
        let row = tx
            .load_automation(name)?
            .filter(|row| row.kind == AutomationKind::Sensor)
            .ok_or_else(|| refusal(SENSOR_NOT_FOUND, format!("no sensor is named {name}")))?;
        if row.state != AutomationState::Active {
            let hint = if row.state == AutomationState::Paused {
                format!("; resume it first (rflow sensors resume {name})")
            } else {
                String::new()
            };
            return Err(refusal(
                SENSOR_REFUSED,
                format!("sensor {name} is {}{hint}", row.state.as_str()),
            ));
        }
        let manual = json!({"actor": actor, "at_ms": now_ms});
        let step = evaluate(&mut tx, &row, now_ms, MAX_DISCOVERY_PAGE, Some(&manual))?;
        let stored = step
            .mutations
            .iter()
            .rev()
            .find_map(|mutation| match mutation {
                Mutation::UpdateAutomation { row, .. } => Some(row.clone()),
                _ => None,
            })
            .expect("an evaluation updates its row");
        tx.apply(step.mutations)?;
        committed(tx)?;
        Ok(stored)
    }

    /// Evaluation `n` of sensor `name`, if one was recorded.
    pub fn sensor_evaluation(
        &mut self,
        name: &str,
        n: i64,
    ) -> Result<Option<AutomationEvaluationRow>> {
        require(valid_key(name) && n >= 1)?;
        let mut tx = self.store.begin(Intent::Read)?;
        let Some(mut found) = tx
            .load_evaluations(name, Some(n - 1), 1)?
            .into_iter()
            .find(|row| row.evaluation == n)
        else {
            return Ok(None);
        };
        let mut budget = MAX_DISCOVERY_PAGE as usize;
        crate::project::annotate_refused(&mut tx, name, &mut found, &mut budget)?;
        Ok(Some(found))
    }

    /// Pause sensor `name`: no evaluation starts until it is resumed. An
    /// outstanding evaluation still completes and is applied. A no-op on a
    /// paused sensor.
    pub fn pause_sensor(&mut self, name: &str) -> Result<AutomationRow> {
        self.change_sensor(name, |row, now_ms| {
            let mut next = row.clone();
            if row.state == AutomationState::Active {
                next.state = AutomationState::Paused;
                next.paused_at_ms = Some(now_ms);
                next.due_at_ms = None;
            }
            Ok(next)
        })
    }

    /// Resume paused sensor `name`: it is due at once. A no-op on an active
    /// sensor.
    pub fn resume_sensor(&mut self, name: &str) -> Result<AutomationRow> {
        self.change_sensor(name, |row, now_ms| {
            let mut next = row.clone();
            if row.state == AutomationState::Paused {
                next.state = AutomationState::Active;
                next.paused_at_ms = None;
                next.due_at_ms = Some(now_ms);
            }
            Ok(next)
        })
    }

    /// Set sensor `name`'s cursor to `cursor` (a JSON document; `None`
    /// clears it), increasing its revision so an outstanding evaluation that
    /// read the old one is `cursor_superseded`. Requests already made are
    /// kept: an evaluation after the reset that returns an old key with the
    /// same payload replays it, never a second run.
    pub fn reset_sensor_cursor(
        &mut self,
        name: &str,
        cursor: Option<&Json>,
    ) -> Result<AutomationRow> {
        let cursor = cursor.map(canonical);
        if cursor
            .as_ref()
            .is_some_and(|cursor| cursor.len() > CURSOR_BYTES)
        {
            return Err(refusal(
                SENSOR_REFUSED,
                format!("a cursor is at most {CURSOR_BYTES} bytes of canonical JSON"),
            ));
        }
        self.change_sensor(name, |row, now_ms| {
            let mut next = row.clone();
            next.cursor = cursor;
            next.revision = row.revision + 1;
            if row.state == AutomationState::Active {
                next.due_at_ms = Some(now_ms);
            }
            Ok(next)
        })
    }
}
