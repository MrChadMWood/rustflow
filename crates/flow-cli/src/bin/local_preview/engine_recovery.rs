//! `rflow recovery list | inspect | resolve | context | evaluators` on the
//! execution engine (`context` reads what a recovery evaluator would, and
//! `evaluators` shows what the applied ones decided).
//!
//! Selected by `--db PATH`, `--postgres` or a shared deployment's
//! `--backend NAME | --profile FILE`; the older positional recovery verbs of
//! the route-based stores are untouched. The commands only read
//! holds and record one resolution action: every rule about what an action
//! may do is `flow_engine::protect::decide_resolve`.

use super::{Error, Outcome, Result, Target, engine_error, invocation, open_postgres, open_sqlite};
use flow_engine::{
    Engine, Envelope, HoldView, MAX_ACTOR_BYTES, MAX_EXPLANATION_BYTES, Output, REPEAT_RISK,
    Resolve, ResolveRequest, Status, valid_actor, valid_explanation,
};
use flow_model::native_task::{Fence, MAX_DISCOVERY_PAGE, valid_key};
use flow_store_api::{HoldRow, HoldState, InvocationState, ReservationRow, ResolutionRow, Store};
use serde::Deserialize;
use serde_json::{Value, json};
use std::ffi::OsString;
use std::path::PathBuf;

/// The largest retained-result document `resolve --result` reads.
const MAX_RESULT_BYTES: u64 = 1 << 20;

/// Whether `recovery ...` names an engine deployment.
pub fn owns(args: &[OsString]) -> bool {
    // The older native forms name a database positionally (`list NATIVE_DB`)
    // or with `--postgres-socket`; any other flag form is this module's, so
    // a missing deployment is named here rather than refused bare.
    matches!(
        args.first().and_then(|verb| verb.to_str()),
        Some("list" | "inspect" | "resolve" | "context" | "evaluators")
    ) && (args[1..].iter().any(|arg| {
        arg == "--db" || arg == "--postgres" || arg == "--backend" || arg == "--profile"
    }) || args.get(1).is_none_or(|arg| {
        arg.to_str().is_some_and(|arg| {
            arg.starts_with("--") && !matches!(arg, "--postgres-socket" | "--help")
        })
    }))
}

#[derive(Default)]
struct Options {
    sqlite: Option<PathBuf>,
    postgres: bool,
    run: Option<String>,
    task: Option<String>,
    epoch: Option<i64>,
    after: Option<String>,
    limit: Option<u32>,
    action: Option<String>,
    actor: Option<String>,
    explanation: Option<String>,
    evidence: Option<String>,
    risk: Option<String>,
    result: Option<PathBuf>,
    /// `reconcile-completion --value JSON`: the operator-confirmed value of
    /// the held dispatch's one `return` slot.
    value: Option<String>,
    /// `reconcile-completion --consumed RECEIPT [--changed-rows N]`:
    /// a consumer task's consumption result, as the target recorded it.
    consumed: Option<String>,
    changed_rows: Option<i64>,
    // `context|evaluators --evaluator NAME [--evaluation N]`.
    evaluator: Option<String>,
    evaluation: Option<i64>,
}

/// A malformed `rflow recovery list|inspect|resolve` command line, named.
fn usage(message: impl std::fmt::Display) -> Error {
    Error::Engine(format!(
        "ENGINE_RECOVERY_USAGE: {message}; see `rflow recovery --help`; nothing was read or \
         recorded"
    ))
}

fn parse(args: impl Iterator<Item = OsString>, allowed: &[&str]) -> Result<Options> {
    let mut options = Options::default();
    let mut seen: Vec<String> = Vec::new();
    let mut args = args;
    while let Some(flag) = args.next() {
        let name = flag
            .to_str()
            .filter(|name| allowed.contains(name))
            .ok_or_else(|| {
                usage(format!(
                    "{} is not an option of this command; it accepts {}",
                    flag.to_string_lossy(),
                    allowed.join(", ")
                ))
            })?
            .to_owned();
        if seen.iter().any(|s| s == &name) {
            return Err(usage(format!("{name} is given twice")));
        }
        seen.push(name.clone());
        if name == "--postgres" {
            options.postgres = true;
            continue;
        }
        let value = args
            .next()
            .filter(|value| !value.is_empty())
            .ok_or_else(|| usage(format!("{name} needs a non-empty value")))?;
        if name == "--db" {
            options.sqlite = Some(PathBuf::from(value));
            continue;
        }
        if name == "--result" {
            options.result = Some(PathBuf::from(value));
            continue;
        }
        let text = value
            .into_string()
            .map_err(|_| usage(format!("the value of {name} is not UTF-8 text")))?;
        let slot =
            match name.as_str() {
                "--evaluation" => {
                    options.evaluation =
                        Some(text.parse().ok().filter(|n| *n > 0).ok_or_else(|| {
                            usage("--evaluation must be a positive whole number")
                        })?);
                    continue;
                }
                "--changed-rows" => {
                    options.changed_rows = Some(
                        text.parse()
                            .ok()
                            .filter(|n| *n >= 0)
                            .ok_or_else(|| usage("--changed-rows must be a whole number"))?,
                    );
                    continue;
                }
                "--epoch" => {
                    options.epoch = Some(
                        text.parse()
                            .ok()
                            .filter(|n| *n > 0)
                            .ok_or_else(|| usage("--epoch must be a positive whole number"))?,
                    );
                    continue;
                }
                "--limit" => {
                    options.limit = Some(
                        text.parse()
                            .ok()
                            .filter(|n| (1..=MAX_DISCOVERY_PAGE).contains(n))
                            .ok_or_else(|| {
                                usage(format!(
                                    "--limit must be a whole number from 1 to {MAX_DISCOVERY_PAGE}"
                                ))
                            })?,
                    );
                    continue;
                }
                // `RUN/TASK/EPOCH` of the last hold of the previous page.
                "--after" => &mut options.after,
                "--risk" => {
                    options.risk = Some(text);
                    continue;
                }
                "--run" => &mut options.run,
                "--task" => &mut options.task,
                "--action" => &mut options.action,
                "--actor" => &mut options.actor,
                "--explanation" => &mut options.explanation,
                "--evidence" => &mut options.evidence,
                "--value" => &mut options.value,
                "--consumed" => &mut options.consumed,
                "--evaluator" => &mut options.evaluator,
                _ => return Err(Error::Usage),
            };
        *slot = Some(text);
    }
    Ok(options)
}

fn hold_json(hold: &HoldRow) -> Value {
    json!({
        "run": hold.run,
        "task": hold.task,
        "epoch": hold.epoch,
        "reason": hold.reason.as_str(),
        "commit": hold.commit,
        "opened_at_ms": hold.opened_at_ms,
        "state": hold.state.as_str(),
    })
}

fn reservation_json(row: &ReservationRow) -> Value {
    json!({
        "run": row.run,
        "task": row.task,
        "epoch": row.epoch,
        "kind": row.scope.kind.as_str(),
        "name": row.scope.name,
        "slice": row.scope.slice,
        "generation": row.generation,
        "state": row.state.as_str(),
    })
}

fn resolution_json(row: &ResolutionRow) -> Value {
    json!({
        "run": row.run,
        "task": row.task,
        "epoch": row.epoch,
        "action": row.action.as_str(),
        "actor": row.actor,
        "explanation": row.explanation,
        "evidence": row.evidence,
        "commit": row.commit,
        "scopes": serde_json::from_str::<Value>(&row.scopes).unwrap_or(Value::Null),
        "digest": row.digest,
        "at_ms": row.at_ms,
        // Recorded by a recovery evaluator (`evaluator:NAME`).
        "automatic": row.actor.starts_with(flow_engine::automation::recovery::ACTOR_PREFIX),
    })
}

// Recovery evaluators.
/// `context --run RUN --task TASK --epoch N --evaluator NAME`: the context a
/// recovery evaluator's run would read for that hold, whether the applied
/// evaluator selects it and what it may do. Reads only; `rflow recovery
/// evaluate --dry-run` runs the body on it.
fn context<S: Store>(engine: &mut Engine<S>, options: &Options) -> Result<(Value, u8)> {
    let (Some(run), Some(task), Some(epoch), Some(name)) = (
        options.run.as_deref(),
        options.task.as_deref(),
        options.epoch,
        options.evaluator.as_deref(),
    ) else {
        return Err(usage("give --run, --task, --epoch and --evaluator"));
    };
    Ok(
        match engine
            .recovery_context(name, run, task, epoch)
            .map_err(engine_error)?
        {
            Some(mut found) => {
                found["version"] = json!(1);
                found["route"] = json!("engine");
                found["found"] = json!(true);
                (found, 0)
            }
            None => (
                json!({"version": 1, "route": "engine", "found": false, "run": run,
                       "task": task, "epoch": epoch}),
                1,
            ),
        },
    )
}

/// `evaluators [--evaluator NAME [--evaluation N]] [--after X] [--limit N]`:
/// the applied recovery evaluators, or one with a page of the holds it was
/// asked about (by key) and its latest decisions.
fn evaluators<S: Store>(engine: &mut Engine<S>, options: &Options) -> Result<(Value, u8)> {
    use super::super::deployment::project;
    use flow_store_api::AutomationKind;
    let Some(name) = options.evaluator.as_deref() else {
        if options.evaluation.is_some() {
            return Err(usage("--evaluation needs --evaluator NAME"));
        }
        let limit = options.limit.unwrap_or(MAX_DISCOVERY_PAGE);
        let rows = engine
            .list_automations(AutomationKind::Recovery, options.after.as_deref(), limit)
            .map_err(engine_error)?;
        return Ok((
            json!({
                "version": 1,
                "route": "engine",
                "evaluators": rows.iter().map(project::automation_json).collect::<Vec<_>>(),
                "next_after": (rows.len() == limit as usize)
                    .then(|| rows.last().map(|row| row.name.clone())).flatten(),
            }),
            0,
        ));
    };
    let view = engine
        .show_automation(name, options.after.as_deref(), options.limit.unwrap_or(20))
        .map_err(engine_error)?;
    let Some(view) = view.filter(|view| view.row.kind == AutomationKind::Recovery) else {
        return Ok((
            json!({"version": 1, "route": "engine", "found": false, "evaluator": name}),
            1,
        ));
    };
    let mut response = project::automation_view_json(&view);
    response["route"] = json!("engine");
    response["found"] = json!(true);
    if let Some(n) = options.evaluation {
        let found = engine.sensor_evaluation(name, n).map_err(engine_error)?;
        response["evaluation"] = found.as_ref().map_or(Value::Null, project::evaluation_json);
    }
    Ok((response, 0))
}
// End recovery evaluators.

/// `list [--after RUN/TASK/EPOCH] [--limit N]`: open holds, oldest key first.
fn list<S: Store>(engine: &mut Engine<S>, options: &Options) -> Result<Value> {
    let after = options
        .after
        .as_deref()
        .map(|cursor| {
            let mut parts = cursor.split('/');
            match (parts.next(), parts.next(), parts.next(), parts.next()) {
                (Some(run), Some(task), Some(epoch), None)
                    if valid_key(run) && valid_key(task) && epoch.parse::<i64>().is_ok() =>
                {
                    Ok((
                        run.to_owned(),
                        task.to_owned(),
                        epoch.parse().unwrap_or_default(),
                    ))
                }
                _ => Err(usage(
                    "--after must be RUN/TASK/EPOCH, the `next` value of the previous page",
                )),
            }
        })
        .transpose()?;
    let limit = options.limit.unwrap_or(MAX_DISCOVERY_PAGE);
    let holds = engine.holds(after.as_ref(), limit).map_err(engine_error)?;
    let next = (holds.len() == limit as usize)
        .then(|| holds.last())
        .flatten()
        .map(|hold| format!("{}/{}/{}", hold.run, hold.task, hold.epoch));
    Ok(json!({
        "version": 1,
        "route": "engine",
        "holds": holds.iter().map(hold_json).collect::<Vec<_>>(),
        "next": next,
    }))
}

fn view_json(view: &HoldView) -> Value {
    let hold = &view.detail.hold;
    let held =
        view.invocation.state == InvocationState::Held && view.invocation.epoch == hold.epoch;
    json!({
        "version": 1,
        "route": "engine",
        "found": true,
        "hold": hold_json(hold),
        "invocation": {
            "state": view.invocation.state.as_str(),
            "epoch": view.invocation.epoch,
            "once": view.invocation.once,
            "cancel_requested": view.invocation.cancel_requested,
        },
        // Whether this hold still decides its invocation.
        "decides_invocation": hold.state == HoldState::Open && held,
        "reservations": view.detail.reservations.iter().map(reservation_json).collect::<Vec<_>>(),
        "overlapping_reservations": view.scopes.reservations.iter().map(reservation_json).collect::<Vec<_>>(),
        "once_admissions": view.scopes.once.iter().map(|once| json!({
            "name": once.scope.name,
            "slice": once.scope.slice,
            "run": once.run,
            "task": once.task,
            "epoch": once.epoch,
            "state": once.state.as_str(),
            "repeat_authorised": once.repeat_authorised,
            "admitted_at_ms": once.admitted_at_ms,
        })).collect::<Vec<_>>(),
        "resolutions": view.detail.resolutions.iter().map(resolution_json).collect::<Vec<_>>(),
    })
}

/// The retained result `resolve --action reconcile-completion --result PATH`
/// reads: the fence the result was produced under, its commit id and the
/// exact output bytes as text.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Retained {
    fence: Fence,
    commit: String,
    outputs: Vec<RetainedOutput>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RetainedOutput {
    slot: String,
    codec_contract: String,
    bytes: String,
}

fn retained(path: &std::path::Path) -> Result<Envelope> {
    use std::io::Read;
    let mut raw = Vec::new();
    std::fs::File::open(path)
        .and_then(|file| file.take(MAX_RESULT_BYTES + 1).read_to_end(&mut raw))
        .map_err(|error| Error::Engine(format!("ENGINE_RESULT_UNREADABLE: {error}")))?;
    if raw.len() as u64 > MAX_RESULT_BYTES {
        return Err(Error::Engine(
            "ENGINE_RESULT_INVALID: the retained result is too large".to_owned(),
        ));
    }
    let retained: Retained = serde_json::from_slice(&raw)
        .map_err(|error| Error::Engine(format!("ENGINE_RESULT_INVALID: {error}")))?;
    Ok(Envelope {
        fence: retained.fence,
        commit: retained.commit,
        status: Status::Succeeded,
        outputs: retained
            .outputs
            .into_iter()
            .map(|output| {
                Output::inline(
                    &output.slot,
                    &output.codec_contract,
                    output.bytes.into_bytes(),
                )
            })
            .collect(),
        report: Vec::new(),
        checks: Vec::new(),
        evaluation: None,
        empty: Vec::new(),
        paced: Vec::new(),
        capture: None,
        consumption: None,
        expanded: None,
    })
}

/// What `reconcile-completion --value` and `--consumed` read of the held
/// dispatch.
struct Held {
    fence: Fence,
    /// The invocation's output slot contracts, as stored.
    slots: String,
    /// The held invocation, whose consumer ports `--consumed` confirms.
    invocation: flow_store_api::InvocationRow,
}

/// The result `reconcile-completion --value JSON` records: the held
/// dispatch's one `return` slot, with the default codec, holding the
/// confirmed value as the worker would have encoded it (plain JSON is its
/// own `value/1` encoding). Its commit is derived from the fence and the
/// bytes, so the identical confirmation replays and another conflicts.
fn confirmed(value: &str, held: Held) -> Result<Envelope> {
    let slots: Vec<flow_engine::SlotContract> =
        serde_json::from_str(&held.slots).map_err(|_| {
            Error::Engine(
                "ENGINE_STORE: the held task's stored output slots are invalid".to_owned(),
            )
        })?;
    let contract = super::default_codec_contract();
    let [slot] = &slots[..] else {
        return Err(invalid(
            "--value confirms a task's one return value; this task declares named outputs, so \
             give --result PATH",
        ));
    };
    if slot.slot != super::RETURN_SLOT || slot.codec_contract != contract {
        return Err(invalid(
            "--value confirms a value of the default codec; this task declares its own codec, \
             so give --result PATH",
        ));
    }
    let parsed: Value = serde_json::from_str(value).map_err(|error| {
        invalid(format!(
            "--value must be one JSON value, such as 42, \"done\" or {{\"rows\": 3}}: {error}"
        ))
    })?;
    if !plain(&parsed) {
        return Err(invalid(
            "--value must be plain JSON: integers within signed 64 bits, finite numbers and \
             objects without a \"$\" key",
        ));
    }
    let bytes = parsed.to_string().into_bytes();
    let fence_text = serde_json::to_string(&held.fence).map_err(|_| Error::Contract)?;
    let mut digest_input = format!("rustflow/confirmed-value/v1\0{fence_text}\0").into_bytes();
    digest_input.extend_from_slice(&bytes);
    Ok(Envelope {
        commit: flow_model::identity::blob_digest(&digest_input),
        fence: held.fence,
        status: Status::Succeeded,
        outputs: vec![Output::inline(super::RETURN_SLOT, &contract, bytes)],
        report: Vec::new(),
        checks: Vec::new(),
        evaluation: None,
        empty: Vec::new(),
        paced: Vec::new(),
        capture: None,
        consumption: None,
        expanded: None,
    })
}

/// Whether a JSON value is its own default-codec encoding: the registry
/// tags any other value with a `"$"` object.
fn plain(value: &Value) -> bool {
    match value {
        Value::Number(number) => {
            number.is_i64() || (number.is_f64() && number.as_f64().is_some_and(f64::is_finite))
        }
        Value::Array(items) => items.iter().all(plain),
        Value::Object(map) => !map.contains_key("$") && map.values().all(plain),
        _ => true,
    }
}

/// A refusal of `recovery resolve` that says what is wrong and how to fix it.
fn invalid(message: impl std::fmt::Display) -> Error {
    Error::Engine(format!(
        "ENGINE_RESOLUTION_INVALID: {message}; nothing was recorded"
    ))
}

const ACTIONS: &str = "reconcile-completion, established-non-start, release-exclusion, \
                       authorise-repeat or abandon";

/// The resolution action of `options`. `held` reads the held dispatch's
/// fence and output slots, which `--value` needs.
fn action(options: &Options, held: impl FnOnce() -> Result<Held>) -> Result<Resolve> {
    let name = options
        .action
        .as_deref()
        .ok_or_else(|| invalid(format!("give --action, one of {ACTIONS}")))?;
    // Flags that belong to one action are refused on every other.
    let extra = |risk: bool, result: bool| {
        if options.risk.is_some() && !risk {
            return Err(invalid(format!(
                "--risk applies only to authorise-repeat, not {name}"
            )));
        }
        if (options.result.is_some()
            || options.value.is_some()
            || options.consumed.is_some()
            || options.changed_rows.is_some())
            && !result
        {
            return Err(invalid(format!(
                "--result, --value, --consumed and --changed-rows apply only to \
                 reconcile-completion, not {name}"
            )));
        }
        Ok(())
    };
    let evidence = |needed: bool| match (needed, options.evidence.is_some()) {
        (true, false) => Err(invalid(format!(
            "{name} asserts a fact about the held dispatch: give --evidence with the \
             sha256:<64 hex> digest of the assessment you relied on"
        ))),
        _ => Ok(()),
    };
    Ok(match name {
        "reconcile-completion" => {
            extra(false, true)?;
            evidence(true)?;
            if options.changed_rows.is_some() && options.consumed.is_none() {
                return Err(invalid("--changed-rows goes with --consumed RECEIPT"));
            }
            match (
                options.result.as_deref(),
                options.value.as_deref(),
                options.consumed.as_deref(),
            ) {
                (Some(path), None, None) => Resolve::ReconcileCompletion(Box::new(retained(path)?)),
                (None, Some(value), None) => {
                    Resolve::ReconcileCompletion(Box::new(confirmed(value, held()?)?))
                }
                (None, None, Some(receipt)) => {
                    let held = held()?;
                    let envelope = flow_engine::consumers::reconciliation(
                        held.fence,
                        &held.invocation,
                        receipt,
                        options.changed_rows,
                    )
                    .map_err(|why| invalid(format!("--consumed: {why}")))?;
                    Resolve::ReconcileCompletion(Box::new(envelope))
                }
                _ => {
                    return Err(invalid(
                        "reconcile-completion needs one of --value JSON, the value the held \
                         dispatch returned, --result PATH, its retained result document, or \
                         --consumed RECEIPT, the target's record of a consumer task's \
                         operation",
                    ));
                }
            }
        }
        "established-non-start" => {
            extra(false, false)?;
            evidence(true)?;
            Resolve::EstablishedNonStart
        }
        "release-exclusion" => {
            extra(false, false)?;
            evidence(true)?;
            Resolve::ReleaseExclusion
        }
        "authorise-repeat" => {
            extra(true, false)?;
            match options.risk.as_deref() {
                Some(REPEAT_RISK) => {}
                _ => {
                    return Err(invalid(format!(
                        "authorise-repeat accepts that the held dispatch may overlap or repeat \
                         its effects: give --risk {REPEAT_RISK}"
                    )));
                }
            }
            Resolve::AuthoriseRepeat {
                risk: REPEAT_RISK.to_owned(),
            }
        }
        "abandon" => {
            extra(false, false)?;
            Resolve::Abandon
        }
        other => {
            return Err(invalid(format!(
                "unknown --action {other:?}; use one of {ACTIONS}"
            )));
        }
    })
}

/// `--actor` and `--explanation`, checked with the engine's own rules.
fn audit_text(options: &Options) -> Result<(String, String)> {
    let actor = options
        .actor
        .clone()
        .ok_or_else(|| invalid("give --actor, the name of the person recording this action"))?;
    if !valid_actor(&actor) {
        return Err(invalid(format!(
            "--actor must be a name without spaces or control characters, at most \
             {MAX_ACTOR_BYTES} bytes, such as alice or ops@example.com"
        )));
    }
    let explanation = options
        .explanation
        .clone()
        .ok_or_else(|| invalid("give --explanation, a sentence saying why this action is safe"))?;
    if !valid_explanation(&explanation) {
        return Err(invalid(format!(
            "--explanation must be a non-blank sentence on one line, without control \
             characters, at most {MAX_EXPLANATION_BYTES} bytes"
        )));
    }
    Ok((actor, explanation))
}

fn resolve<S: Store>(engine: &mut Engine<S>, options: &Options) -> Result<Value> {
    let (Some(run), Some(task), Some(epoch)) = (
        options.run.as_deref(),
        options.task.as_deref(),
        options.epoch,
    ) else {
        return Err(invalid(
            "give --run, --task and --epoch of the hold, as `rflow recovery list` shows them",
        ));
    };
    let (actor, explanation) = audit_text(options)?;
    if options
        .evidence
        .as_deref()
        .is_some_and(|digest| !flow_model::native_task::valid_digest(digest))
    {
        return Err(invalid(
            "--evidence must be a digest written sha256:<64 lowercase hex>",
        ));
    }
    let id = invocation(engine, run, task)?;
    let namespace = engine.deployment().namespace.clone();
    let action = action(options, || {
        let view = engine.hold(&id, Some(epoch)).map_err(engine_error)?;
        let (Some(attempt), Some(view)) = (view.as_ref().and_then(|v| v.attempt.as_ref()), &view)
        else {
            return Err(invalid(format!(
                "no held dispatch of {run}/{task} at epoch {epoch} to reconcile; run `rflow \
                 recovery inspect` for the hold"
            )));
        };
        Ok(Held {
            fence: attempt.fence(&namespace),
            slots: view.invocation.output_slots.clone(),
            invocation: view.invocation.clone(),
        })
    })?;
    let request = ResolveRequest {
        id,
        epoch,
        actor,
        explanation,
        evidence: options.evidence.clone(),
        action,
    };
    let resolved = engine.resolve(&request).map_err(|error| match error {
        flow_engine::Error::Rejected(reason) => Error::Engine(format!(
            "ENGINE_RESOLUTION_REFUSED: {}; nothing was recorded. Stale: no open \
             hold at that epoch; run `rflow recovery list` for the current one. Conflict: the \
             hold's record contradicts the action (a cancelled task can only be abandoned or \
             established as not started), or a different request already recorded it. \
             Invalid: the request does not match the hold",
            reason.as_str()
        )),
        other => engine_error(other),
    })?;
    // A reconciled or abandoned task settles here; its dependants become
    // ready (or upstream-failed) now, not only when a worker next looks,
    // so a `resume` of a run another hold still blocks runs them. An exact
    // replay propagates again: the step is idempotent.
    while engine.propagate(PROPAGATION_STEPS).map_err(engine_error)? {}
    let state = engine
        .hold(&request.id, Some(request.epoch))
        .map_err(engine_error)?
        .map(|view| view_json(&view));
    Ok(json!({
        "version": 1,
        "route": "engine",
        "replayed": resolved.replayed,
        "resolution": resolution_json(&resolved.record),
        "after": state,
    }))
}

fn inspect<S: Store>(engine: &mut Engine<S>, options: &Options) -> Result<(Value, u8)> {
    let (Some(run), Some(task)) = (options.run.as_deref(), options.task.as_deref()) else {
        return Err(usage("give --run and --task of the hold"));
    };
    let id = invocation(engine, run, task)?;
    Ok(
        match engine.hold(&id, options.epoch).map_err(engine_error)? {
            Some(view) => (view_json(&view), 0),
            None => (
                json!({"version": 1, "route": "engine", "found": false, "run": run, "task": task}),
                1,
            ),
        },
    )
}

const BACKEND: [&str; 2] = ["--db", "--postgres"];
/// Propagation pages one step of the drain after a resolution evaluates.
const PROPAGATION_STEPS: u32 = 16;

/// The command after `recovery`, for the lines [`owns`] selected.
/// The flags of one recovery verb, after the backend flags.
fn verb_flags(verb: Option<&str>) -> Result<&'static [&'static str]> {
    Ok(match verb {
        Some("list") => &["--after", "--limit"],
        Some("inspect") => &["--run", "--task", "--epoch"],
        // Recovery evaluators.
        Some("context") => &["--run", "--task", "--epoch", "--evaluator"],
        Some("evaluators") => &["--evaluator", "--evaluation", "--after", "--limit"],
        Some("resolve") => &[
            "--run",
            "--task",
            "--epoch",
            "--action",
            "--actor",
            "--explanation",
            "--evidence",
            "--risk",
            "--result",
            "--value",
            "--consumed",
            "--changed-rows",
        ],
        _ => return Err(Error::Usage),
    })
}

fn run<S: Store>(engine: &mut Engine<S>, verb: &str, options: &Options) -> Result<(Value, u8)> {
    match verb {
        "list" => Ok((list(engine, options)?, 0)),
        "inspect" => inspect(engine, options),
        // Recovery evaluators.
        "context" => context(engine, options),
        "evaluators" => evaluators(engine, options),
        _ => Ok((resolve(engine, options)?, 0)),
    }
}

/// One recovery verb on a shared deployment's engine.
struct OnDeployment {
    verb: String,
    options: Options,
}

impl super::super::deployment::EngineJob for OnDeployment {
    type Output = (Value, u8);

    fn run<S: Store>(self, engine: &mut Engine<S>) -> Result<(Value, u8)> {
        run(engine, &self.verb, &self.options)
    }
}

pub fn dispatch(args: Vec<OsString>) -> Result<Outcome> {
    let mut args = args.into_iter();
    let verb = args.next().and_then(|verb| verb.into_string().ok());
    let allowed = verb_flags(verb.as_deref())?;
    let verb = verb.unwrap_or_default();
    let (profile, args) = super::super::deployment::profile_args(args.collect())?;
    if let Some(profile) = profile {
        let options = parse(args.into_iter(), allowed)?;
        let (response, code) =
            super::super::deployment::with_engine(&profile, OnDeployment { verb, options })?;
        return Ok(Outcome::Reply(response, code));
    }
    let allowed: Vec<&str> = BACKEND.iter().chain(allowed).copied().collect();
    let options = parse(args.into_iter(), &allowed)?;
    if options.sqlite.is_some() == options.postgres {
        return Err(usage(
            "name the deployment with exactly one of --target T, --db PATH, --postgres, \
             --backend NAME and --profile FILE",
        ));
    }
    let target = Target::from_backend(options.sqlite.clone(), options.postgres)?;
    let (response, code) = with_engine!(&target, false, |engine| run(engine, &verb, &options)?)?;
    Ok(Outcome::Reply(response, code))
}
