//! `flow recovery list | inspect | resolve` on the execution engine.
//!
//! Selected by `--db PATH` or `--postgres`; the older positional recovery
//! verbs of the route-based stores are untouched. The commands only read
//! holds and record one resolution action: every rule about what an action
//! may do is `flow_engine::protect::decide_resolve`.

use super::{Error, Outcome, Result, Target, engine_error, invocation, open_postgres, open_sqlite};
use flow_engine::{
    Engine, Envelope, HoldView, Output, REPEAT_RISK, Resolve, ResolveRequest, Status,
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
    matches!(
        args.first().and_then(|verb| verb.to_str()),
        Some("list" | "inspect" | "resolve")
    ) && args[1..]
        .iter()
        .any(|arg| arg == "--db" || arg == "--postgres")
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
}

fn parse(args: impl Iterator<Item = OsString>, allowed: &[&str]) -> Result<Options> {
    let mut options = Options::default();
    let mut seen: Vec<String> = Vec::new();
    let mut args = args;
    while let Some(flag) = args.next() {
        let name = flag
            .to_str()
            .filter(|name| allowed.contains(name) && !seen.iter().any(|s| s == name))
            .ok_or(Error::Usage)?
            .to_owned();
        seen.push(name.clone());
        if name == "--postgres" {
            options.postgres = true;
            continue;
        }
        let value = args
            .next()
            .filter(|value| !value.is_empty())
            .ok_or(Error::Usage)?;
        if name == "--db" {
            options.sqlite = Some(PathBuf::from(value));
            continue;
        }
        if name == "--result" {
            options.result = Some(PathBuf::from(value));
            continue;
        }
        let text = value.into_string().map_err(|_| Error::Usage)?;
        let slot = match name.as_str() {
            "--epoch" => {
                options.epoch = Some(text.parse().ok().filter(|n| *n > 0).ok_or(Error::Usage)?);
                continue;
            }
            "--limit" => {
                options.limit = Some(
                    text.parse()
                        .ok()
                        .filter(|n| (1..=MAX_DISCOVERY_PAGE).contains(n))
                        .ok_or(Error::Usage)?,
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
    })
}

/// `list [--after RUN/TASK/EPOCH] [--limit N]`: open holds, oldest key first.
fn list<S: Store>(engine: &mut Engine<S>, options: &Options) -> Result<Value> {
    let after = options
        .after
        .as_deref()
        .map(|cursor| {
            let mut parts = cursor.split('/');
            match (parts.next(), parts.next(), parts.next(), parts.next()) {
                (Some(run), Some(task), Some(epoch), None) if valid_key(run) && valid_key(task) => {
                    let epoch: i64 = epoch.parse().map_err(|_| Error::Usage)?;
                    Ok((run.to_owned(), task.to_owned(), epoch))
                }
                _ => Err(Error::Usage),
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
    })
}

fn action(options: &Options) -> Result<Resolve> {
    let name = options.action.as_deref().ok_or(Error::Usage)?;
    // Flags that belong to one action are refused on every other.
    let extra = |risk: bool, result: bool| {
        (options.risk.is_some() == risk && options.result.is_some() == result)
            .then_some(())
            .ok_or(Error::Usage)
    };
    Ok(match name {
        "reconcile-completion" => {
            extra(false, true)?;
            let path = options.result.as_deref().ok_or(Error::Usage)?;
            Resolve::ReconcileCompletion(Box::new(retained(path)?))
        }
        "established-non-start" => {
            extra(false, false)?;
            Resolve::EstablishedNonStart
        }
        "release-exclusion" => {
            extra(false, false)?;
            Resolve::ReleaseExclusion
        }
        "authorise-repeat" => {
            extra(true, false)?;
            Resolve::AuthoriseRepeat {
                risk: options.risk.clone().ok_or(Error::Usage)?,
            }
        }
        "abandon" => {
            extra(false, false)?;
            Resolve::Abandon
        }
        _ => return Err(Error::Usage),
    })
}

fn resolve<S: Store>(engine: &mut Engine<S>, options: &Options) -> Result<Value> {
    let (run, task) = (
        options.run.as_deref().ok_or(Error::Usage)?,
        options.task.as_deref().ok_or(Error::Usage)?,
    );
    let request = ResolveRequest {
        id: invocation(engine, run, task)?,
        epoch: options.epoch.ok_or(Error::Usage)?,
        actor: options.actor.clone().ok_or(Error::Usage)?,
        explanation: options.explanation.clone().ok_or(Error::Usage)?,
        evidence: options.evidence.clone(),
        action: action(options)?,
    };
    let resolved = engine.resolve(&request).map_err(|error| match error {
        flow_engine::Error::Rejected(reason) => Error::Engine(format!(
            "ENGINE_RESOLUTION_REFUSED: {reason:?}; nothing was recorded. Invalid: a missing \
             evidence digest or, for authorise-repeat, a --risk other than {REPEAT_RISK}. \
             Stale: no open hold at that epoch. Conflict: the hold's record contradicts the \
             action, or a different request already recorded it"
        )),
        other => engine_error(other),
    })?;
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
    let (run, task) = (
        options.run.as_deref().ok_or(Error::Usage)?,
        options.task.as_deref().ok_or(Error::Usage)?,
    );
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

/// The command after `recovery`, for the lines [`owns`] selected.
pub fn dispatch(args: Vec<OsString>) -> Result<Outcome> {
    let mut args = args.into_iter();
    let verb = args.next().and_then(|verb| verb.into_string().ok());
    let allowed: &[&str] = match verb.as_deref() {
        Some("list") => &["--after", "--limit"],
        Some("inspect") => &["--run", "--task", "--epoch"],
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
        ],
        _ => return Err(Error::Usage),
    };
    let allowed: Vec<&str> = BACKEND.iter().chain(allowed).copied().collect();
    let options = parse(args, &allowed)?;
    let target = Target::from_backend(options.sqlite.clone(), options.postgres)?;
    let (response, code) = with_engine!(&target, false, |engine| match verb.as_deref() {
        Some("list") => (list(engine, &options)?, 0),
        Some("inspect") => inspect(engine, &options)?,
        _ => (resolve(engine, &options)?, 0),
    })?;
    Ok(Outcome::Reply(response, code))
}
