//! `rflow streams list|show|start|pass`: a deployment's ordered streams,
//! their units, live occupants and operator marks (R32-M4-04). Every
//! answer is one JSON document; `--json` says so explicitly.
//!
//! ```text
//! rflow streams list [--waiting] [--after NAME] [--limit N]
//! rflow streams show STREAM [--after POSITION] [--to POSITION] [--limit N]
//! rflow streams start STREAM --at POSITION --actor NAME --reason TEXT
//! rflow streams pass STREAM POSITION --actor NAME --reason TEXT
//! ```
//!
//! A position is a unit's key as `streams show` prints it; an instant
//! (`YYYY-MM-DDTHH:MM:SSZ`) or a date (`YYYY-MM-DD`, its midnight UTC) is
//! read as the interval position of that tick.
//! Reading needs the deployment's read role; a mark writes, so it needs a
//! login that may write (the runtime role, or the schema owner).

use super::{Backend, PostgresStore, store_error};
use super::{Error, Profile, Result, engine_error, project_error, refused, write_response};
use flow_core::tick;
use flow_engine::Engine;
use flow_engine::evidence::Node;
use flow_engine::order::{MarkAction, MarkRequest};
use flow_engine::streams::{MAX_STREAM_PAGE, Marked, Occupant, StreamView};
use flow_model::native_task::MAX_DISCOVERY_PAGE;
use flow_store_api::orders::{OrderMarkRow, OrderStreamRow, OrderUnitRow, facts_text};
use serde_json::{Value as Json, json};
use std::collections::BTreeMap;
use std::ffi::OsString;

/// The units `show` prints by default.
const SHOW_UNITS: u32 = 20;

struct Args {
    positional: Vec<String>,
    values: BTreeMap<String, String>,
    waiting: bool,
}

impl Args {
    fn number<T: std::str::FromStr>(&mut self, flag: &str) -> Result<Option<T>> {
        self.values
            .remove(flag)
            .map(|text| text.parse::<T>().map_err(|_| Error::Usage))
            .transpose()
    }

    fn required(&mut self, flag: &str) -> Result<String> {
        self.values.remove(flag).ok_or(Error::Usage)
    }
}

/// Exactly `count` positionals and `--flag VALUE` pairs, each flag in
/// `allowed` at most once; `--json` is accepted anywhere, `--waiting` where
/// `waiting` allows it.
fn split(args: Vec<OsString>, allowed: &[&str], count: usize, waiting: bool) -> Result<Args> {
    let mut out = Args {
        positional: Vec::new(),
        values: BTreeMap::new(),
        waiting: false,
    };
    let mut args = args
        .into_iter()
        .map(|arg| arg.into_string().map_err(|_| Error::Usage));
    let mut json_seen = false;
    while let Some(arg) = args.next().transpose()? {
        if arg == "--json" {
            if std::mem::replace(&mut json_seen, true) {
                return Err(Error::Usage);
            }
            continue;
        }
        if arg == "--waiting" && waiting {
            if std::mem::replace(&mut out.waiting, true) {
                return Err(Error::Usage);
            }
            continue;
        }
        if !arg.starts_with("--") {
            if out.positional.len() == count {
                return Err(Error::Usage);
            }
            out.positional.push(arg);
            continue;
        }
        if !allowed.contains(&arg.as_str()) {
            return Err(Error::Usage);
        }
        let value = args
            .next()
            .transpose()?
            .filter(|value| !value.is_empty())
            .ok_or(Error::Usage)?;
        if out.values.insert(arg, value).is_some() {
            return Err(Error::Usage);
        }
    }
    if out.positional.len() != count {
        return Err(Error::Usage);
    }
    Ok(out)
}

fn profile(profile: Option<Profile>) -> Result<Profile> {
    match profile {
        Some(profile) => Ok(profile),
        None => Profile::load(&Profile::locate(None, None)?),
    }
}

/// A position as given: an instant, or a date (its midnight UTC), is the
/// interval position of that tick.
fn position(text: String) -> String {
    let date = text.len() == 10 && text.as_bytes()[4] == b'-' && text.as_bytes()[7] == b'-';
    let instant = if date {
        tick::parse_rfc3339(&format!("{text}T00:00:00Z"))
    } else {
        tick::parse_rfc3339(&text)
    };
    match instant {
        Some(at_s) => tick::key(at_s),
        None => text,
    }
}

fn stream_json(name: &str, row: Option<&OrderStreamRow>) -> Json {
    json!({
        "name": name,
        "start": row.and_then(|row| row.start.clone()),
        "revision": row.map(|row| row.revision),
        "created_at_ms": row.map(|row| row.created_at_ms),
        "changed_at_ms": row.map(|row| row.changed_at_ms),
    })
}

fn facts_json(row: &OrderUnitRow) -> Json {
    serde_json::from_str(&facts_text(&row.facts)).unwrap_or(Json::Null)
}

fn unit_json(row: &OrderUnitRow) -> Json {
    json!({
        "position": row.position,
        "label": row.label,
        "revision": row.revision,
        "facts": facts_json(row),
        "grouped": row.grouped,
        "commit": row.commit,
        "run": row.run,
        "task": row.task,
        "accepted_at_ms": row.accepted_at_ms,
        "changed_at_ms": row.changed_at_ms,
    })
}

fn mark_json(row: &OrderMarkRow) -> Json {
    json!({
        "action": row.action.as_str(),
        "position": (!row.position.is_empty()).then_some(&row.position),
        "start": row.value,
        "actor": row.actor,
        "reason": row.explanation,
        "record_digest": row.record_digest,
        "at_ms": row.at_ms,
    })
}

/// What an operator does about an occupant its order leaf holds back.
fn next_step(stream: &str, gate: &Node) -> Option<String> {
    let predecessor = gate.json["predecessor"].as_str().unwrap_or("POSITION");
    match gate.json["reason"].as_str()? {
        "no_start_boundary" => Some(format!(
            "the stream has no start: rflow streams start {stream} --at POSITION"
        )),
        "missing" => Some(format!(
            "nobody requested {predecessor}: run it (a backfill, or rflow run FLOW --schedule \
             NAME --tick INSTANT), or rflow streams pass {stream} {predecessor}"
        )),
        "pending" if gate.json["held"] == true => Some(format!(
            "{predecessor} is held: resolve it (rflow recovery list), or rflow streams pass \
             {stream} {predecessor}"
        )),
        "pending" => Some(format!("{predecessor} has not finished: wait for it")),
        "unsatisfied" => Some(format!(
            "{predecessor} ended without the required facts: repair it with rflow rerun \
             --parent RUN, or rflow streams pass {stream} {predecessor}"
        )),
        _ => None,
    }
}

fn occupant_json(stream: &str, occupant: &Occupant) -> Json {
    let row = &occupant.row;
    let mut out = json!({
        "run": row.member.run,
        "task": row.member.task,
        "state": row.state.as_str(),
        "epoch": row.epoch,
        "not_before_ms": row.not_before_ms,
    });
    if let Some(gate) = &occupant.gate {
        out["gate"] = gate.json.clone();
        if let Some(next) = next_step(stream, gate) {
            out["next"] = next.into();
        }
    }
    out
}

fn view_json(view: &StreamView, deployment: Json) -> Json {
    let mut occupants: BTreeMap<&str, Vec<Json>> = BTreeMap::new();
    for occupant in &view.occupants {
        occupants
            .entry(occupant.row.member.position.as_str())
            .or_default()
            .push(occupant_json(&view.name, occupant));
    }
    json!({
        "version": 1,
        "deployment": deployment,
        "stream": stream_json(&view.name, view.row.as_ref()),
        "units": view.units.iter().map(|unit| {
            let mut out = unit_json(unit);
            out["occupants"] = occupants.remove(unit.position.as_str()).unwrap_or_default().into();
            out
        }).collect::<Vec<_>>(),
        "marks": view.marks.iter().map(mark_json).collect::<Vec<_>>(),
        "next_after": view.next_after,
        "now_ms": view.now_ms,
    })
}

fn marked_json(marked: &Marked, name: &str, deployment: Json) -> Json {
    json!({
        "version": 1,
        "deployment": deployment,
        "replayed": marked.replayed,
        "mark": mark_json(&marked.mark),
        "stream": stream_json(name, marked.stream.as_ref()),
        "unit": marked.unit.as_ref().map(unit_json),
    })
}

pub(super) fn command(args: Vec<OsString>) -> Result<u8> {
    let (chosen, mut args) = super::profile_args(args)?;
    if args.is_empty() {
        return Err(Error::Usage);
    }
    let verb = args.remove(0).into_string().map_err(|_| Error::Usage)?;
    let response = match verb.as_str() {
        "list" => {
            let mut args = split(args, &["--after", "--limit"], 0, true)?;
            let after = args.values.remove("--after");
            let limit = args.number("--limit")?.unwrap_or(MAX_DISCOVERY_PAGE);
            let profile = profile(chosen)?;
            let rows = with_profile!(profile, |engine| engine
                .list_streams(after.as_deref(), limit, args.waiting)
                .map_err(project_error))?;
            json!({
                "version": 1,
                "deployment": profile.describe(),
                "streams": rows.iter().map(|summary| {
                    let mut out = stream_json(&summary.name, summary.row.as_ref());
                    out["latest"] = summary.latest.as_ref().map_or(Json::Null, |unit| json!({
                        "position": unit.position,
                        "label": unit.label,
                        "facts": facts_json(unit),
                        "commit": unit.commit,
                        "run": unit.run,
                    }));
                    out["live"] = summary.live.into();
                    out["ready"] = summary.ready.into();
                    if summary.more {
                        out["more"] = true.into();
                    }
                    out
                }).collect::<Vec<_>>(),
                "next_after": (rows.len() == limit as usize)
                    .then(|| rows.last().map(|row| row.name.clone())).flatten(),
            })
        }
        "show" => {
            let mut args = split(args, &["--after", "--to", "--limit"], 1, false)?;
            let name = args.positional.remove(0);
            let after = args.values.remove("--after").map(position);
            let to = args.values.remove("--to").map(position);
            let limit = args.number("--limit")?.unwrap_or(SHOW_UNITS);
            if !(1..=MAX_STREAM_PAGE).contains(&limit) {
                return Err(Error::Usage);
            }
            let profile = profile(chosen)?;
            let view = with_profile!(profile, |engine| engine
                .show_stream(&name, after.as_deref(), to.as_deref(), limit)
                .map_err(project_error))?
            .ok_or_else(|| {
                refused(
                    flow_engine::order::ORDER_STREAM_UNKNOWN,
                    format!("no stream {name} in this deployment; see `rflow streams list`"),
                )
            })?;
            view_json(&view, profile.describe())
        }
        "start" | "pass" => {
            let count = if verb == "pass" { 2 } else { 1 };
            let allowed: &[&str] = if verb == "start" {
                &["--at", "--actor", "--reason"]
            } else {
                &["--actor", "--reason"]
            };
            let mut args = split(args, allowed, count, false)?;
            let stream = args.positional.remove(0);
            let action = if verb == "start" {
                MarkAction::Start {
                    at: position(args.required("--at")?),
                }
            } else {
                MarkAction::Pass {
                    position: position(args.positional.remove(0)),
                }
            };
            let request = MarkRequest {
                stream: stream.clone(),
                action,
                actor: args.required("--actor")?,
                explanation: args.required("--reason")?,
            };
            let profile = profile(chosen)?;
            let marked = with_profile!(profile, |engine| engine
                .mark_stream(&request)
                .map_err(mark_error))?;
            marked_json(&marked, &stream, profile.describe())
        }
        _ => return Err(Error::Usage),
    };
    write_response(&response)?;
    Ok(0)
}

/// A refused mark: invalid audit text is named, as `recovery resolve` does.
fn mark_error(error: flow_engine::Error) -> Error {
    match error {
        flow_engine::Error::Rejected(flow_model::native_task::Rejection::Invalid) => refused(
            "ORDER_MARK_INVALID",
            "give a stream name, a position, --actor (a name without spaces or control \
             characters, at most 256 bytes) and --reason (one line of text, at most 2048 \
             bytes)",
        ),
        flow_engine::Error::Rejected(flow_model::native_task::Rejection::Inactive) => {
            engine_error(error)
        }
        other => project_error(other),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(list: &[&str]) -> Vec<OsString> {
        list.iter().map(OsString::from).collect()
    }

    #[test]
    fn split_takes_operands_flags_and_switches() {
        let parsed = split(
            args(&["s", "--json", "--waiting", "--limit", "3"]),
            &["--limit"],
            1,
            true,
        )
        .unwrap();
        assert_eq!(parsed.positional, ["s"]);
        assert!(parsed.waiting);
        assert_eq!(parsed.values["--limit"], "3");
        assert!(split(args(&["--waiting"]), &[], 0, false).is_err());
        assert!(split(args(&[]), &[], 1, false).is_err());
        assert!(split(args(&["a", "b"]), &[], 1, false).is_err());
        assert!(split(args(&["--to"]), &["--to"], 0, false).is_err());
    }

    #[test]
    fn an_instant_is_the_position_of_its_tick() {
        assert_eq!(position("2026-01-02T00:00:00Z".into()), "20260102T000000Z");
        assert_eq!(position("20260102T000000Z".into()), "20260102T000000Z");
        assert_eq!(position("2026-01-02".into()), "20260102T000000Z");
        assert_eq!(position("eu-7".into()), "eu-7");
    }
}
