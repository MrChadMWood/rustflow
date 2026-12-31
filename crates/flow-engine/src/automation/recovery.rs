//! Recovery evaluators (AU-11): an automation of kind `recovery` whose
//! evaluations are runs of its one-task evaluator flow, one per open hold
//! its selector matches. The body reads the hold and returns one resolution
//! action or none; the completion transaction that accepts the body's
//! result records the action through [`protect::decide_resolve`], exactly
//! as an operator's `rflow recovery resolve`.
//!
//! - [`Engine::evaluate_recovery`] is the recovery arm of the evaluation
//!   pass. A read transaction pages the open holds after the row's cursor
//!   and assembles, for each hold the selector matches that has no request
//!   of this evaluator yet, the run context its evaluation reads (hold,
//!   task, attempt, worker, resolutions, automatic actions, the held task's
//!   order when it is ordered, the held run's own context). It locks no
//!   invocation. The write transaction then locks
//!   the automation row, records finished evaluator runs (`failed` when one
//!   failed or was cancelled), and inserts one request per new hold, keyed
//!   by a digest of `(run, task, epoch)`. The request row is the record: an
//!   evaluator never runs twice for one hold.
//! - [`accept`] runs inside [`Engine::complete`] after the evaluator task's
//!   outcome is accepted. Lock order: the evaluator's invocation and
//!   attempt, its automation row and request row, then the held invocation,
//!   the hold and its scopes. No transaction takes a held invocation first
//!   and an evaluator's group second. It writes one evaluation row:
//!   `resolved` (the resolution row is written with it, actor
//!   `evaluator:NAME`), `no_action`, or `resolution_refused` with the rule
//!   that refused it: an action outside `allow`, `max-actions` reached, a
//!   resolution recorded on the hold after the evaluation read it, a paused
//!   or retired evaluator, or `decide_resolve`'s own `stale`, `conflict` or
//!   `invalid`.
//! - The dispatcher submits each request like any other; a request whose
//!   hold closed before dispatch is recorded `skipped: hold_closed`.
//!
//! `reconcile_completion` is never offered: on this route the held
//! attempt's success envelope is retained by no store and no host, only by
//! the lost worker's process until it died, so an operator supplies it with
//! `rflow recovery resolve --result PATH`. A plan whose `allow` lists it is
//! refused, and a body that returns it is refused at acceptance.
//!
//! See "Recovery evaluators" in this crate's `ARCHITECTURE.md`.

use super::admit::{self, Member, OnFailure, Order, Policy, Standing};
use super::schedule::{FAILURE_RETRY_MS, TARGET_RETRY_MS};
use crate::envelope::RecoveryDecision;
use crate::project::{Value as Setting, canonical, duration_ms, refusal, stored_values};
use crate::protect::{self, Resolve, ResolveRequest};
use crate::*;
use flow_model::identity::blob_digest;
use serde_json::{Value as Json, json};

/// The actor prefix of an evaluator's resolution: `evaluator:NAME`. An
/// operator command may not use it.
pub const ACTOR_PREFIX: &str = "evaluator:";
/// An operator resolution whose actor starts with [`ACTOR_PREFIX`].
pub const RESOLUTION_ACTOR_RESERVED: &str = "RESOLUTION_ACTOR_RESERVED";
/// A recovery evaluator's request whose hold closed before it was
/// dispatched (recorded `skipped: hold_closed`).
pub const HOLD_CLOSED: &str = "HOLD_CLOSED";
/// A recovery evaluator's project settings the plan refuses.
pub const RECOVERY_INVALID: &str = "RECOVERY_INVALID";
/// The key prefix of a recovery evaluator's requests: `hold-` and 32 hex
/// digits of the hold's digest.
pub const KEY_PREFIX: &str = "hold-";
/// How often a recovery evaluator scans the open holds, by default.
pub const DEFAULT_EVERY_MS: i64 = 30_000;
/// The shortest scan interval. A scan that finds nothing writes nothing a
/// worker counts as progress, so a short interval never keeps a worker
/// from exiting idle.
pub const MIN_EVERY_MS: i64 = 1_000;
/// `max-actions` unless the project sets it: one automatic action per
/// task of a run, then the operator.
pub const DEFAULT_MAX_ACTIONS: i64 = 1;
/// The largest `max-actions`.
pub const MAX_ACTIONS_LIMIT: i64 = 100;
/// Holds listed in one evaluation's explanation, at most.
const EXPLAINED: usize = 32;

/// The actions an evaluator may list in `allow` and return.
pub const OFFERED: &[ResolutionAction] = &[
    ResolutionAction::ReconcileCompletion,
    ResolutionAction::EstablishedNonStart,
    ResolutionAction::ReleaseExclusion,
    ResolutionAction::AuthoriseRepeat,
    ResolutionAction::Abandon,
];

/// Refuse an operator resolution recorded under an evaluator's identity.
pub fn refuse_evaluator_actor(actor: &str) -> Result<()> {
    if actor.starts_with(ACTOR_PREFIX) {
        return Err(refusal(
            RESOLUTION_ACTOR_RESERVED,
            format!(
                "actor names starting with {ACTOR_PREFIX} are recovery evaluators' own; give \
                 the name of the person recording this action"
            ),
        ));
    }
    Ok(())
}

/// The request key of the hold `(run, task, epoch)`.
pub fn hold_key(run: &str, task: &str, epoch: i64) -> String {
    let digest =
        blob_digest(format!("rustflow/recovery-hold/v1\0{run}\0{task}\0{epoch}").as_bytes());
    let hex = digest.trim_start_matches("sha256:");
    format!("{KEY_PREFIX}{}", &hex[..32])
}

/// A recovery evaluator's applied settings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Settings {
    /// The flow whose holds it evaluates (`select.flow`).
    pub flow: String,
    /// The one task, or every task of the flow (`select.task`).
    pub task: Option<String>,
    /// The hold reasons it evaluates; empty: every reason (`select.reason`).
    pub reasons: Vec<HoldReason>,
    /// The actions it may take (`allow`, required).
    pub allow: Vec<ResolutionAction>,
    /// Automatic actions per task of a run, by every evaluator, after which
    /// this one is refused (`max-actions`, default 1).
    pub max_actions: i64,
    /// The minimum age of a hold before it is evaluated (`after`).
    pub after_ms: i64,
    /// How often the open holds are scanned (`every`, default 30s).
    pub every_ms: i64,
}

impl Settings {
    fn matches(&self, flow: Option<&str>, hold: &HoldRow) -> bool {
        flow == Some(self.flow.as_str())
            && self.task.as_ref().is_none_or(|task| *task == hold.task)
            && (self.reasons.is_empty() || self.reasons.contains(&hold.reason))
    }
}

fn setting<'a>(values: &'a [Setting], path: &str) -> Option<&'a Json> {
    values
        .iter()
        .find(|value| value.path == path)
        .map(|value| &value.value)
        .filter(|value| !value.is_null())
}

fn interval(
    values: &[Setting],
    path: &str,
    default: i64,
    min: i64,
) -> std::result::Result<i64, String> {
    match setting(values, path) {
        None => Ok(default),
        Some(Json::String(text)) => duration_ms(text)
            .flatten()
            .filter(|ms| *ms >= min)
            .ok_or_else(|| format!("{path} must be a duration of at least {}s", min / 1000)),
        Some(_) => Err(format!("{path} must be a duration")),
    }
}

/// The settings of a recovery evaluator from its effective values, or why
/// they are refused.
pub fn settings_of(values: &[Setting]) -> std::result::Result<Settings, String> {
    let flow = setting(values, "select.flow")
        .and_then(Json::as_str)
        .filter(|flow| valid_key(flow))
        .ok_or("select.flow must name the flow whose holds it evaluates")?
        .to_owned();
    let task = match setting(values, "select.task") {
        None => None,
        Some(Json::String(task)) if valid_key(task) => Some(task.clone()),
        Some(_) => return Err("select.task must be a task name".to_owned()),
    };
    let words = |path: &str| -> std::result::Result<Vec<String>, String> {
        match setting(values, path) {
            None => Ok(Vec::new()),
            Some(Json::String(word)) => Ok(vec![word.clone()]),
            Some(Json::Array(items)) => items
                .iter()
                .map(|item| {
                    item.as_str()
                        .map(str::to_owned)
                        .ok_or_else(|| format!("{path} must be a list of words"))
                })
                .collect(),
            Some(_) => Err(format!("{path} must be a word or a list of words")),
        }
    };
    let mut reasons = Vec::new();
    for word in words("select.reason")? {
        let reason = HoldReason::parse(&word).ok_or_else(|| {
            format!(
                "select.reason {word} is not a hold reason (prior_dispatch_unresolved, \
                 cancelled_after_admission or accepted_failure)"
            )
        })?;
        if !reasons.contains(&reason) {
            reasons.push(reason);
        }
    }
    if setting(values, "allow").is_none() {
        return Err("allow is required: list the actions this evaluator may take".to_owned());
    }
    let mut allow = Vec::new();
    for word in words("allow")? {
        let action = ResolutionAction::parse(&word)
            .filter(|action| OFFERED.contains(action))
            .ok_or_else(|| {
                format!(
                    "allow {word} is not an action (reconcile_completion, \
                     established_non_start, release_exclusion, authorise_repeat or abandon)"
                )
            })?;
        if !allow.contains(&action) {
            allow.push(action);
        }
    }
    if allow.is_empty() {
        return Err("allow must list at least one action".to_owned());
    }
    let max_actions = match setting(values, "max-actions") {
        None => DEFAULT_MAX_ACTIONS,
        Some(number) => number
            .as_i64()
            .filter(|n| (1..=MAX_ACTIONS_LIMIT).contains(n))
            .ok_or_else(|| {
                format!("max-actions must be a whole number from 1 to {MAX_ACTIONS_LIMIT}")
            })?,
    };
    Ok(Settings {
        flow,
        task,
        reasons,
        allow,
        max_actions,
        after_ms: interval(values, "after", 0, 1_000)?,
        every_ms: interval(values, "every", DEFAULT_EVERY_MS, MIN_EVERY_MS)?,
    })
}

/// The settings stored in an automation row's document.
pub fn settings(document: &str) -> std::result::Result<Settings, String> {
    let values = stored_values(document).ok_or("the definition is not a value document")?;
    settings_of(&values)
}

/// Plan-time check of a recovery evaluator against the flows of the
/// desired state: its selector names a declared, ordinary flow (and one of
/// its tasks), and its settings are valid.
pub(crate) fn check(
    name: &str,
    values: &[Setting],
    flows: &[crate::project::DesiredFlow],
) -> Result<()> {
    let invalid = |why: String| refusal(RECOVERY_INVALID, format!("recovery {name}: {why}"));
    let settings = settings_of(values).map_err(invalid)?;
    let Some(target) = flows.iter().find(|flow| flow.name == settings.flow) else {
        return Err(invalid(format!(
            "select.flow {} is not a flow the project declares",
            settings.flow
        )));
    };
    if target.plan.evaluator.is_some() {
        return Err(invalid(format!(
            "select.flow {} is an evaluator; holds of evaluator runs are never evaluated",
            settings.flow
        )));
    }
    if let Some(task) = &settings.task
        && !target.plan.tasks.iter().any(|spec| spec.task == *task)
    {
        return Err(invalid(format!(
            "select.task {task} is not a task of flow {}",
            settings.flow
        )));
    }
    Ok(())
}

/// Everything about one hold an evaluation reads, loaded without locks.
pub(crate) struct Facts {
    hold: HoldRow,
    run: RunRow,
    invocation: InvocationRow,
    attempt: Option<AttemptRow>,
    worker: Option<WorkerRow>,
    resolutions: Vec<ResolutionRow>,
    automatic: i64,
    /// The held task's order, `{stream, position, waiting}`
    /// ([`crate::order::hold_order`]), when it is ordered.
    order: Option<Json>,
    /// What the held invocation was given of its consumer ports (CAP-04):
    /// one entry per consumer, with the operation identity the target
    /// records it by.
    consumption: Vec<Json>,
}

/// Versions listed per consumer in a recovery context, at most.
const CONTEXT_VERSIONS: usize = 32;

/// The consumption entries of a held invocation: its `admitted`
/// applications by consumer, in delivery order.
fn held_consumption<T: Tx>(tx: &mut T, id: &InvocationId) -> Result<Vec<Json>> {
    let mut rows = tx.load_owned_applications(&id.run, Some(&id.task))?;
    rows.sort_by(|a, b| {
        (a.consumer.as_str(), a.version()).cmp(&(b.consumer.as_str(), b.version()))
    });
    let mut out: Vec<Json> = Vec::new();
    for row in rows {
        if out
            .last()
            .is_none_or(|entry| entry["consumer"] != row.consumer.as_str())
        {
            out.push(json!({
                "consumer": row.consumer,
                "generation": row.generation,
                "sequence": row.sequence,
                "operation": row.operation,
                "count": 0,
                "versions": [],
            }));
        }
        let entry = out.last_mut().expect("pushed above");
        entry["count"] = json!(entry["count"].as_u64().unwrap_or(0) + 1);
        if let Some(versions) = entry["versions"].as_array_mut()
            && versions.len() < CONTEXT_VERSIONS
        {
            versions.push(json!({
                "asset": row.asset,
                "partition": row.partition,
                "commit": row.commit,
            }));
        }
    }
    Ok(out)
}

/// Automatic actions already recorded on `(run, task)`, at every epoch up
/// to `epoch`, by any evaluator.
fn automatic_actions<T: Tx>(tx: &mut T, run: &str, task: &str, epoch: i64) -> Result<i64> {
    let mut count = 0;
    for at in 1..=epoch {
        if let Some(detail) = tx.load_hold(run, task, at)? {
            count += detail
                .resolutions
                .iter()
                .filter(|resolution| resolution.actor.starts_with(ACTOR_PREFIX))
                .count() as i64;
        }
    }
    Ok(count)
}

/// Load the facts of `hold`, under a read intent; `None` when its run or
/// invocation is gone.
fn facts<T: Tx>(tx: &mut T, hold: &HoldRow) -> Result<Option<Facts>> {
    let Some(summary) = tx.load_run_summary(&hold.run)? else {
        return Ok(None);
    };
    let id = InvocationId {
        run: hold.run.clone(),
        revision: summary.run.revision.clone(),
        task: hold.task.clone(),
    };
    let settle = tx.load_settle_context(&id)?;
    let Some(invocation) = settle.invocation else {
        return Ok(None);
    };
    let Some(detail) = tx.load_hold(&hold.run, &hold.task, hold.epoch)? else {
        return Ok(None);
    };
    let attempt = settle.attempt.filter(|attempt| attempt.epoch == hold.epoch);
    let worker = match &attempt {
        Some(attempt) => tx.load_worker(&attempt.worker_incarnation)?,
        None => None,
    };
    let automatic = automatic_actions(tx, &hold.run, &hold.task, hold.epoch)?;
    let order = crate::order::hold_order(tx, &invocation)?;
    let consumption = held_consumption(tx, &id)?;
    Ok(Some(Facts {
        order,
        consumption,
        hold: detail.hold,
        run: summary.run,
        invocation,
        attempt,
        worker,
        resolutions: detail.resolutions,
        automatic,
    }))
}

/// Whether `flow` is an automation's evaluator flow: holds of its runs are
/// never evaluated.
fn evaluator_flow<T: Tx>(tx: &mut T, flow: Option<&str>) -> Result<bool> {
    Ok(match flow {
        Some(flow) => tx.load_automation(flow)?.is_some_and(|row| {
            matches!(row.kind, AutomationKind::Sensor | AutomationKind::Recovery)
                && row.flow.as_deref() == Some(flow)
        }),
        None => false,
    })
}

/// The run context of the evaluation of one hold by evaluator `name`,
/// bounded to [`CONTEXT_BYTES`]: the held run's own context, then the
/// resolutions and the scopes are dropped, in that order, until it fits.
pub(crate) fn context(name: &str, key: &str, facts: &Facts) -> String {
    let hold = &facts.hold;
    let invocation = &facts.invocation;
    let scopes: Vec<Json> = protect::scopes_of(invocation)
        .unwrap_or_default()
        .iter()
        .map(|scope| json!({"kind": scope.kind.as_str(), "name": scope.name, "slice": scope.slice}))
        .collect();
    let attempt = facts.attempt.as_ref().map(|attempt| {
        json!({
            "id": attempt.id,
            "epoch": attempt.epoch,
            "state": attempt.state.as_str(),
            "worker": attempt.worker_incarnation,
            "started_at_ms": attempt.started_at_ms,
            "lease_until_ms": attempt.lease_until_ms,
            "ended_at_ms": attempt.ended_at_ms,
            "failure_class": attempt.failure_class,
        })
    });
    let worker = facts.worker.as_ref().map(|worker| {
        json!({
            "incarnation": worker.incarnation,
            "logical_id": worker.logical_id,
            "host": worker.host,
            "last_seen_at_ms": worker.last_seen_at_ms,
            "draining": worker.drain_requested_at_ms.is_some(),
        })
    });
    let resolutions: Vec<Json> = facts
        .resolutions
        .iter()
        .map(|resolution| {
            json!({
                "action": resolution.action.as_str(),
                "actor": resolution.actor,
                "at_ms": resolution.at_ms,
            })
        })
        .collect();
    let run_context = facts
        .run
        .context
        .as_deref()
        .and_then(|context| serde_json::from_str::<Json>(context).ok())
        .unwrap_or(Json::Null);
    let mut document = json!({
        "automation": name,
        "kind": "recovery",
        "key": key,
        "hold": {
            "run": hold.run,
            "revision": invocation.id.revision,
            "task": hold.task,
            "epoch": hold.epoch,
            "reason": hold.reason.as_str(),
            "opened_at_ms": hold.opened_at_ms,
            "commit": hold.commit,
            "flow": facts.run.flow,
        },
        "task": {
            "loss_policy": loss_policy_str(invocation.loss_policy),
            "once": invocation.once,
            "scopes": scopes,
            "retries_used": invocation.retries_used,
            "cancel_requested": invocation.cancel_requested
                || facts.run.cancel_requested_at_ms.is_some(),
        },
        "attempt": attempt,
        "worker": worker,
        "resolutions": resolutions,
        "resolution_count": facts.resolutions.len(),
        "automatic_actions": facts.automatic,
        "order": facts.order,
        "consumption": facts.consumption,
        "run_context": run_context,
    });
    for drop in ["run_context", "resolutions", "versions", "scopes"] {
        if let Ok(text) = crate::context_document(&document) {
            return text;
        }
        if drop == "versions" {
            if let Some(entries) = document["consumption"].as_array_mut() {
                for entry in entries {
                    entry["versions"] = json!([]);
                }
            }
        } else if drop == "scopes" {
            document["task"]["scopes"] = json!([]);
        } else {
            document[drop] = if drop == "resolutions" {
                json!([])
            } else {
                Json::Null
            };
        }
    }
    crate::context_document(&document).expect("a recovery context without lists is bounded")
}

/// One hold the scan found for evaluation.
struct Candidate {
    member: Member,
    hold: (String, String, i64),
}

/// What the read half of a scan found.
struct Scan {
    row: AutomationRow,
    settings: std::result::Result<Settings, String>,
    candidates: Vec<Candidate>,
    /// The last hold scanned when the page was full: the next scan
    /// continues after it.
    resume: Option<(String, String, i64)>,
    /// The earliest time a hold too young for `after` becomes old enough.
    ripe_at_ms: Option<i64>,
}

fn cursor_after(cursor: Option<&str>) -> Option<(String, String, i64)> {
    let value: Json = serde_json::from_str(cursor?).ok()?;
    let after = value.get("after")?.as_array()?;
    Some((
        after.first()?.as_str()?.to_owned(),
        after.get(1)?.as_str()?.to_owned(),
        after.get(2)?.as_i64()?,
    ))
}

fn cursor_text(resume: Option<&(String, String, i64)>) -> Option<String> {
    resume.map(|(run, task, epoch)| canonical(&json!({"after": [run, task, epoch]})))
}

fn listed(holds: &[(String, String, i64)]) -> Json {
    json!(
        holds
            .iter()
            .take(EXPLAINED)
            .map(|(run, task, epoch)| json!({"run": run, "task": task, "epoch": epoch}))
            .collect::<Vec<_>>()
    )
}

/// The hold a recovery evaluation's run context names.
fn context_hold(context: &Json) -> Option<(InvocationId, i64)> {
    let hold = context.get("hold")?;
    Some((
        InvocationId {
            run: hold.get("run")?.as_str()?.to_owned(),
            revision: hold.get("revision")?.as_str()?.to_owned(),
            task: hold.get("task")?.as_str()?.to_owned(),
        },
        hold.get("epoch")?.as_i64()?,
    ))
}

impl<S: Store> Engine<S> {
    /// The recovery arm of the evaluation pass for automation `name`; the
    /// same contract as the pass's other arms: `None` when it is not due.
    pub(crate) fn evaluate_recovery(
        &mut self,
        name: &str,
        items: u32,
    ) -> Result<Option<(Option<EvaluationResult>, u32)>> {
        let Some(scan) = self.scan_holds(name, items)? else {
            return Ok(None);
        };
        let mut tx = self.store.begin(Intent::Write)?;
        let (deployment, now_ms) = tx.load_deployment()?;
        Self::active(&self.deployment, &deployment)?;
        // Lock order: the deployment row (share), then the automation row.
        let Some(row) = tx.load_automation(name)? else {
            return Ok(None);
        };
        if row != scan.row || row.state != AutomationState::Active {
            // Another evaluator moved it since the read: the next pass reads
            // the new row.
            return Ok(None);
        }
        let (mut mutations, _) = admit::track(&mut tx, name, now_ms, items, None)?;
        let mut next = row.clone();
        next.last_evaluated_at_ms = Some(now_ms);
        let mut evaluation = row.evaluation;
        let mut result = None;
        let record = |evaluation: i64,
                      result: EvaluationResult,
                      explanation: Json,
                      requests: i64,
                      run: Option<String>| {
            Mutation::InsertEvaluation(AutomationEvaluationRow {
                automation: name.to_owned(),
                evaluation,
                at_ms: now_ms,
                result,
                revision_before: row.revision,
                revision_after: row.revision,
                requests,
                cut: Some(canonical(&json!({"at_ms": now_ms}))),
                explanation: canonical(&explanation),
                run,
            })
        };
        // An evaluator run that failed or was cancelled decided nothing:
        // the hold stays for the operator and is never requested again.
        let ended: Vec<(String, RunOutcome)> = mutations
            .iter()
            .filter_map(|mutation| match mutation {
                Mutation::UpdateRequest { key, set, .. } => set
                    .outcome
                    .filter(|outcome| *outcome != RunOutcome::Succeeded)
                    .map(|outcome| (key.clone(), outcome)),
                _ => None,
            })
            .collect();
        for (key, outcome) in ended {
            evaluation += 1;
            mutations.push(record(
                evaluation,
                EvaluationResult::Failed,
                json!({"evaluator": key, "outcome": outcome.as_str(), "hold": "left for the operator"}),
                0,
                Some(format!("{name}:{key}")),
            ));
            result = Some(EvaluationResult::Failed);
        }
        let blocked = match &scan.settings {
            Err(why) => Some((
                EvaluationResult::Failed,
                json!({"failed": why}),
                FAILURE_RETRY_MS,
            )),
            Ok(_) => match row.flow.as_deref() {
                None => Some((
                    EvaluationResult::TargetMissing,
                    json!({"target": null}),
                    TARGET_RETRY_MS,
                )),
                Some(flow) => match tx.load_flow(flow)? {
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
            },
        };
        let mut requested = 0u32;
        if let Some((blocked, explanation, retry_ms)) = blocked {
            next.due_at_ms = Some(now_ms + retry_ms);
            if row.last_result != Some(blocked) {
                evaluation += 1;
                mutations.push(record(evaluation, blocked, explanation, 0, None));
            }
            result = Some(blocked);
        } else {
            let settings = scan.settings.as_ref().expect("checked above");
            let mut fresh = Vec::new();
            let mut holds = Vec::new();
            for candidate in scan.candidates {
                // Locks the request row, after the automation row.
                if tx.load_request(name, &candidate.member.key)?.is_none() {
                    holds.push(candidate.hold);
                    fresh.push(candidate.member);
                }
            }
            if !fresh.is_empty() {
                evaluation += 1;
                let policy = Policy {
                    order: Order::Any,
                    on_failure: OnFailure::Wait,
                    batch: u32::MAX,
                    max_outstanding: u32::MAX,
                };
                let admitted = admit::admit(
                    name,
                    evaluation,
                    now_ms,
                    &policy,
                    Standing::default(),
                    fresh.into_iter().map(Ok::<_, ()>),
                )
                .expect("members admit");
                requested = admitted.pending() as u32;
                mutations.push(record(
                    evaluation,
                    EvaluationResult::Requested,
                    json!({"holds": listed(&holds), "hold_count": holds.len()}),
                    i64::from(requested),
                    None,
                ));
                mutations.extend(admitted.requests.into_iter().map(Mutation::InsertRequest));
                result = Some(EvaluationResult::Requested);
            }
            let cursor = cursor_text(scan.resume.as_ref());
            if cursor != row.cursor {
                next.cursor = cursor;
                next.revision = row.revision + 1;
            }
            next.due_at_ms = Some(if scan.resume.is_some() {
                now_ms
            } else {
                let again = now_ms + settings.every_ms;
                scan.ripe_at_ms
                    .map_or(again, |ripe| ripe.clamp(now_ms, again))
            });
        }
        next.evaluation = evaluation;
        if let Some(result) = result {
            next.last_result = Some(result);
        }
        mutations.push(Mutation::UpdateAutomation {
            expect_revision: row.revision,
            expect_evaluation: row.evaluation,
            row: next,
        });
        tx.apply(mutations)?;
        committed(tx)?;
        Ok(Some((result, requested)))
    }

    /// The read half of a scan: the due row and the holds after its cursor
    /// that it may evaluate, with their contexts. Locks nothing.
    fn scan_holds(&mut self, name: &str, items: u32) -> Result<Option<Scan>> {
        let mut tx = self.store.begin(Intent::Read)?;
        let (_, now_ms) = tx.load_deployment()?;
        let Some(row) = tx.load_automation(name)? else {
            return Ok(None);
        };
        if row.kind != AutomationKind::Recovery
            || row.state != AutomationState::Active
            || row.due_at_ms.is_none_or(|due| due > now_ms)
        {
            return Ok(None);
        }
        let settings = settings(&row.document);
        let mut scan = Scan {
            row,
            settings,
            candidates: Vec::new(),
            resume: None,
            ripe_at_ms: None,
        };
        let (Ok(settings), Some(flow)) = (&scan.settings, scan.row.flow.clone()) else {
            return Ok(Some(scan));
        };
        let after = cursor_after(scan.row.cursor.as_deref());
        let page = items.clamp(1, MAX_DISCOVERY_PAGE);
        let holds = tx.load_holds(after.as_ref(), page)?;
        if holds.len() == page as usize {
            scan.resume = holds
                .last()
                .map(|hold| (hold.run.clone(), hold.task.clone(), hold.epoch));
        }
        for hold in holds {
            let ripe = hold.opened_at_ms.saturating_add(settings.after_ms);
            if ripe > now_ms {
                scan.ripe_at_ms = Some(scan.ripe_at_ms.map_or(ripe, |at| at.min(ripe)));
                continue;
            }
            let key = hold_key(&hold.run, &hold.task, hold.epoch);
            if tx.load_request(name, &key)?.is_some() {
                continue;
            }
            let Some(facts) = facts(&mut tx, &hold)? else {
                continue;
            };
            if !settings.matches(facts.run.flow.as_deref(), &facts.hold)
                || evaluator_flow(&mut tx, facts.run.flow.as_deref())?
            {
                continue;
            }
            scan.candidates.push(Candidate {
                member: Member {
                    key: key.clone(),
                    flow: flow.clone(),
                    context: context(name, &key, &facts),
                    ordinal: None,
                    skip: None,
                },
                hold: (hold.run.clone(), hold.task.clone(), hold.epoch),
            });
        }
        Ok(Some(scan))
    }

    /// The run context recovery evaluator `name` would read for the hold
    /// `(run, task, epoch)`, with the hold's flow and reason
    /// (`rflow recovery evaluate --dry-run`). Writes nothing; `None` when
    /// there is no such hold.
    pub fn recovery_context(
        &mut self,
        name: &str,
        run: &str,
        task: &str,
        epoch: i64,
    ) -> Result<Option<Json>> {
        require(valid_key(name) && valid_key(run) && valid_key(task) && epoch > 0)?;
        let mut tx = self.store.begin(Intent::Read)?;
        let (deployment, _) = tx.load_deployment()?;
        Self::active(&self.deployment, &deployment)?;
        let Some(detail) = tx.load_hold(run, task, epoch)? else {
            return Ok(None);
        };
        let Some(facts) = facts(&mut tx, &detail.hold)? else {
            return Ok(None);
        };
        let key = hold_key(run, task, epoch);
        let context = context(name, &key, &facts);
        // What the applied evaluator would do with the hold: whether its
        // selector matches and which actions it may take.
        let applied = tx
            .load_automation(name)?
            .filter(|row| row.kind == AutomationKind::Recovery);
        let settings = applied.as_ref().map(|row| settings(&row.document));
        let own = evaluator_flow(&mut tx, facts.run.flow.as_deref())?;
        let selected = match &settings {
            Some(Ok(settings)) => {
                Json::Bool(settings.matches(facts.run.flow.as_deref(), &facts.hold) && !own)
            }
            _ => Json::Null,
        };
        let allow = match &settings {
            Some(Ok(settings)) => json!(
                settings
                    .allow
                    .iter()
                    .map(|a| a.as_str())
                    .collect::<Vec<_>>()
            ),
            _ => Json::Null,
        };
        Ok(Some(json!({
            "key": key,
            "flow": facts.run.flow,
            "task": task,
            "reason": facts.hold.reason.as_str(),
            "state": facts.hold.state.as_str(),
            "applied": applied.as_ref().map(|row| row.state.as_str()),
            "selected": selected,
            "allow": allow,
            "requested": tx.load_request(name, &key)?.is_some(),
            "context": serde_json::from_str::<Json>(&context).unwrap_or(Json::Null),
        })))
    }
}

/// Apply the decision of an accepted recovery evaluator outcome, in the
/// completion transaction: the mutations to add to the accepted outcome's.
/// A run that is not a request of a recovery evaluator applies nothing.
/// What accepting a recovery evaluator's result writes, and the
/// consumption a `reconcile_completion` it applied reports for the held
/// invocation (CAP-04).
#[derive(Default)]
pub(crate) struct Accepted {
    pub mutations: Vec<Mutation>,
    pub reconciled: Option<(InvocationId, flow_model::native_lifecycle::Consumption)>,
}

impl Accepted {
    fn of(mutations: Vec<Mutation>) -> Self {
        Self {
            mutations,
            reconciled: None,
        }
    }
}

pub(crate) fn accept<T: Tx>(
    tx: &mut T,
    pinned: &Deployment,
    run: &RunRow,
    evaluation: Option<&Evaluation>,
    now_ms: i64,
) -> Result<Accepted> {
    let Some(context) = run
        .context
        .as_deref()
        .and_then(|context| serde_json::from_str::<Json>(context).ok())
    else {
        return Ok(Accepted::default());
    };
    let (Some(name), Some(key)) = (context["automation"].as_str(), context["key"].as_str()) else {
        return Ok(Accepted::default());
    };
    if context["kind"] != "recovery"
        || !key.starts_with(KEY_PREFIX)
        || run.run != format!("{name}:{key}")
    {
        return Ok(Accepted::default());
    }
    let Some((id, epoch)) = context_hold(&context) else {
        return Ok(Accepted::default());
    };
    // Lock order: after the evaluator's invocation and attempt, the
    // automation row and its request row.
    let Some(row) = tx.load_automation(name)? else {
        return Ok(Accepted::default());
    };
    if row.kind != AutomationKind::Recovery || tx.load_request(name, key)?.is_none() {
        return Ok(Accepted::default());
    }
    let n = row.evaluation + 1;
    let mut next = row.clone();
    next.evaluation = n;
    next.last_evaluated_at_ms = Some(now_ms);
    let hold_json = json!({"run": id.run, "task": id.task, "epoch": epoch});
    let mut out = Vec::new();
    let mut finish = |out: &mut Vec<Mutation>, result: EvaluationResult, explanation: Json| {
        next.last_result = Some(result);
        out.push(Mutation::InsertEvaluation(AutomationEvaluationRow {
            automation: name.to_owned(),
            evaluation: n,
            at_ms: now_ms,
            result,
            revision_before: row.revision,
            revision_after: row.revision,
            requests: 0,
            cut: Some(canonical(&json!({
                "resolution_count": context["resolution_count"],
                "at_ms": now_ms,
            }))),
            explanation: canonical(&explanation),
            run: Some(run.run.clone()),
        }));
        out.push(Mutation::UpdateAutomation {
            expect_revision: row.revision,
            expect_evaluation: row.evaluation,
            row: next.clone(),
        });
    };
    let empty = RecoveryDecision {
        action: None,
        reason: String::new(),
        evidence: None,
        risk: None,
        receipt: None,
        changed_rows: None,
    };
    let sensor_shaped = evaluation.is_some_and(|e| !e.requests.is_empty() || e.cursor.is_some());
    let decision = evaluation
        .and_then(|evaluation| evaluation.recovery.as_ref())
        .unwrap_or(&empty);
    let refused = |rule: &str, detail: Json| {
        json!({
            "hold": hold_json,
            "action": decision.action.map(ResolutionAction::as_str),
            "refused": rule,
            "detail": detail,
            "reason": decision.reason,
        })
    };
    let Some(action) = decision.action.filter(|_| !sensor_shaped) else {
        if sensor_shaped {
            let explanation = refused(
                "invalid",
                json!("a recovery evaluator returns a Recovery, not requests"),
            );
            finish(&mut out, EvaluationResult::ResolutionRefused, explanation);
        } else {
            let explanation = json!({"hold": hold_json, "reason": decision.reason});
            finish(&mut out, EvaluationResult::NoAction, explanation);
        }
        return Ok(Accepted::of(out));
    };
    // The evaluator's own rules, narrower than an operator's.
    let settings = settings(&row.document);
    let own = if row.state != AutomationState::Active {
        Some(refused(
            row.state.as_str(),
            json!("the evaluator is not active"),
        ))
    } else if let Err(why) = &settings {
        Some(refused("invalid", json!(why)))
    } else if !settings.as_ref().is_ok_and(|s| s.allow.contains(&action)) {
        Some(refused(
            "not_allowed",
            json!(
                settings
                    .as_ref()
                    .map(|s| s.allow.iter().map(|a| a.as_str()).collect::<Vec<_>>())
                    .unwrap_or_default()
            ),
        ))
    } else if !protect::valid_explanation(&decision.reason) {
        Some(refused(
            "invalid",
            json!("the reason must be a non-blank sentence on one line"),
        ))
    } else {
        None
    };
    if let Some(explanation) = own {
        finish(&mut out, EvaluationResult::ResolutionRefused, explanation);
        return Ok(Accepted::of(out));
    }
    let settings = settings.expect("checked above");
    // Then the held invocation, its hold and its scopes, as `resolve`
    // loads them.
    let settle = tx.load_settle_context(&id)?;
    let Some(detail) = tx.load_hold(&id.run, &id.task, epoch)? else {
        finish(
            &mut out,
            EvaluationResult::ResolutionRefused,
            refused("stale", json!("the hold no longer exists")),
        );
        return Ok(Accepted::of(out));
    };
    let read = context["resolution_count"].as_u64().unwrap_or(0) as usize;
    if detail.resolutions.len() > read {
        finish(
            &mut out,
            EvaluationResult::ResolutionRefused,
            refused(
                "superseded",
                json!({"read": read, "recorded": detail.resolutions.len()}),
            ),
        );
        return Ok(Accepted::of(out));
    }
    let automatic = automatic_actions(tx, &id.run, &id.task, epoch)?;
    if automatic >= settings.max_actions {
        finish(
            &mut out,
            EvaluationResult::ResolutionRefused,
            refused(
                "max_actions",
                json!({"taken": automatic, "max_actions": settings.max_actions}),
            ),
        );
        return Ok(Accepted::of(out));
    }
    let mut reconciled = None;
    let resolve = match action {
        ResolutionAction::EstablishedNonStart => Resolve::EstablishedNonStart,
        ResolutionAction::ReleaseExclusion => Resolve::ReleaseExclusion,
        ResolutionAction::AuthoriseRepeat => Resolve::AuthoriseRepeat {
            risk: decision.risk.clone().unwrap_or_default(),
        },
        ResolutionAction::Abandon => Resolve::Abandon,
        // CAP-04: a consumer task's held dispatch is reconciled from the
        // consumption result the evaluator looked up in the target; any
        // other task's needs its retained result, which only an operator
        // supplies.
        ResolutionAction::ReconcileCompletion => {
            let held = settle.invocation.as_ref().zip(
                settle
                    .attempt
                    .as_ref()
                    .filter(|attempt| attempt.epoch == epoch),
            );
            let built = match (held, decision.receipt.as_deref()) {
                (Some((invocation, attempt)), Some(receipt)) => consumers::reconciliation(
                    attempt.fence(&pinned.namespace),
                    invocation,
                    receipt,
                    decision.changed_rows,
                ),
                (Some(_), None) => Err(
                    "reconcile_completion of a consumer task names the receipt the target \
                     recorded",
                ),
                (None, _) => Err("the held dispatch has no attempt to reconcile"),
            };
            match built {
                Ok(envelope) => {
                    reconciled = envelope.consumption.clone().map(|c| (id.clone(), c));
                    Resolve::ReconcileCompletion(Box::new(envelope))
                }
                Err(why) => {
                    finish(
                        &mut out,
                        EvaluationResult::ResolutionRefused,
                        refused("not_offered", json!(why)),
                    );
                    return Ok(Accepted::of(out));
                }
            }
        }
    };
    let request = ResolveRequest {
        id: id.clone(),
        epoch,
        actor: format!("{ACTOR_PREFIX}{name}"),
        explanation: decision.reason.clone(),
        evidence: decision.evidence.clone(),
        action: resolve,
    };
    let declared = match &settle.invocation {
        Some(invocation) => protect::scopes_of(invocation)?,
        None => Vec::new(),
    };
    let scopes = if declared.is_empty() {
        ScopeContext::default()
    } else {
        tx.load_scopes(&declared, true)?
    };
    // A reconciled consumption records no partitioned slice, and its
    // commit is derived from the held fence, which no other attempt owns.
    let ctx = protect::ResolveContext {
        recording: None,
        pinned,
        settle: &settle,
        detail: &detail,
        scopes: &scopes,
        commit_owner: None,
    };
    match protect::decide_resolve(&ctx, &request) {
        Ok(protect::ResolveDecision::Record(record, mutations)) => {
            out.extend(mutations);
            finish(
                &mut out,
                EvaluationResult::Resolved,
                json!({
                    "hold": hold_json,
                    "action": action.as_str(),
                    "actor": record.actor,
                    "reason": decision.reason,
                    "digest": record.digest,
                }),
            );
        }
        Ok(protect::ResolveDecision::Replay(record)) => {
            reconciled = None;
            finish(
                &mut out,
                EvaluationResult::Resolved,
                json!({
                    "hold": hold_json,
                    "action": action.as_str(),
                    "actor": record.actor,
                    "reason": decision.reason,
                    "digest": record.digest,
                    "replayed": true,
                }),
            );
        }
        Err(Error::Rejected(rejection)) => {
            reconciled = None;
            finish(
                &mut out,
                EvaluationResult::ResolutionRefused,
                refused(rejection.as_str(), json!("refused as for an operator")),
            );
        }
        Err(error) => return Err(error),
    }
    Ok(Accepted {
        mutations: out,
        reconciled,
    })
}

/// Whether `request` is a run of a request of recovery evaluator `flow`:
/// `Some(true)` with its hold open, `Some(false)` with its hold closed,
/// `None` when no request of that evaluator names the run.
pub(crate) fn requested<T: Tx>(
    tx: &mut T,
    flow: &str,
    request: &RunRequest,
) -> Result<Option<bool>> {
    let Some(key) = request
        .run
        .as_deref()
        .and_then(|run| run.strip_prefix(flow))
        .and_then(|rest| rest.strip_prefix(':'))
        .filter(|key| key.starts_with(KEY_PREFIX))
    else {
        return Ok(None);
    };
    if !tx.load_automation(flow)?.is_some_and(|row| {
        row.kind == AutomationKind::Recovery && row.flow.as_deref() == Some(flow)
    }) {
        return Ok(None);
    }
    let Some(stored) = tx.load_request(flow, key)? else {
        return Ok(None);
    };
    if stored.context != request.context.clone().unwrap_or_default() {
        return Ok(None);
    }
    let Some((id, epoch)) = serde_json::from_str::<Json>(&stored.context)
        .ok()
        .as_ref()
        .and_then(context_hold)
    else {
        return Ok(None);
    };
    Ok(Some(tx.load_hold(&id.run, &id.task, epoch)?.is_some_and(
        |detail| detail.hold.state == HoldState::Open,
    )))
}
