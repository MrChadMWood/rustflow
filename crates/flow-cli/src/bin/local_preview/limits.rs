//! `rflow limits list|show|pause|resume`: a deployment's named limits,
//! who holds their slots, who waits, and the operator's pause
//! (R32-M4-02). Every answer is one JSON document; `--json` says so
//! explicitly.
//!
//! ```text
//! rflow limits list
//! rflow limits show NAME
//! rflow limits pause NAME [--for DURATION] [--reason TEXT]
//! rflow limits resume NAME
//! ```
//!
//! A limit is declared in the project file (`limits:`) and written by
//! `rflow project apply`; `list` and `show` only read. A pause is the
//! operator's: it is stored on the limit, admits no member until its time
//! or a resume, and is kept by every later apply. `rflow limits native` is
//! the engine's size-limit table, answered without a deployment.

use super::{Backend, PostgresStore, store_error};
use super::{Error, Profile, Result, engine_error, project_error, refused, write_response};
use flow_engine::limits::{
    LIMIT_INVALID, LIMIT_UNKNOWN, LimitDetail, LimitView, MAX_REASON_BYTES, REPORT_PAGE,
    parse_duration_ms, rate_text, valid_reason,
};
use flow_engine::{Engine, LimitHolder, Wait};
use flow_store_api::ReservationState;
use flow_store_api::limits::{LimitReservationRow, LimitState, LimitWaiter};
use serde_json::{Value as Json, json};
use std::ffi::OsString;

/// What an operator runs to look at the hold that retains a slot.
fn recover(run: &str, task: &str) -> String {
    format!("rflow recovery inspect --run {run} --task {task}")
}

fn limit_json(view: &LimitView) -> Json {
    // A retired limit bounds nothing: it has no free slots to count.
    let free = view
        .row
        .slots
        .filter(|_| view.row.state == LimitState::Active)
        .map(|slots| (slots - view.usage.reserved - view.usage.held).max(0));
    json!({
        "name": view.row.name,
        "state": view.row.state.as_str(),
        "slots": view.row.slots,
        "groups": view.members.groups,
        "tasks": view.members.tasks,
        "revision": view.row.revision,
        "changed_at_ms": view.row.changed_at_ms,
        "running": view.usage.reserved,
        "held": view.usage.held,
        "free": free,
        "waiting": view.usage.waiting,
        // `COUNT/PERIOD`, the whole milliseconds between two units, and
        // the time the next unit is admitted (now, when it is not later).
        "rate": view.row.rate.as_ref().map(rate_text),
        "interval_ms": view.row.rate.map(|rate| rate.interval_ms()),
        "burst": view.row.rate.map(|_| view.row.burst),
        "jitter": view.row.rate.map(|_| format!("{}%", view.row.jitter_pct)),
        "next_unit_ms": view.next_unit_ms(),
        "now_ms": view.now_ms,
        "paused": view.paused(),
        "paused_until_ms": view.paused_until_ms(),
        // `throttled`: the member task whose `Throttled` set the pause;
        // null for an operator's pause.
        "pause": view.pause().map(|pause| json!({
            "at_ms": pause.at_ms,
            "reason": pause.reason,
            "throttled": pause.throttled.map(|by| json!({"run": by.run, "task": by.task})),
        })),
        // How a member that raises `Throttled` waits, as applied.
        "on_throttle": serde_json::from_str::<Json>(&view.row.on_throttle).unwrap_or(Json::Null),
    })
}

fn holder_json(row: &LimitReservationRow) -> Json {
    let held = row.state == ReservationState::Held;
    let mut out = json!({
        "run": row.run,
        "task": row.task,
        "epoch": row.epoch,
        "state": row.state.as_str(),
        "since_ms": row.reserved_at_ms,
    });
    if held {
        out["recover"] = recover(&row.run, &row.task).into();
    }
    out
}

fn waiter_json(waiter: &LimitWaiter) -> Json {
    json!({
        "run": waiter.waiter.run,
        "task": waiter.waiter.task,
        "state": waiter.state.as_str(),
        "waiting_since_ms": waiter.waiter.parked_at_ms,
        "woken_at_ms": waiter.waiter.woken_at_ms,
        "not_before_ms": waiter.not_before_ms,
    })
}

fn detail_json(detail: &LimitDetail, deployment: Json) -> Json {
    let (holds, holders): (Vec<_>, Vec<_>) = detail
        .holders
        .iter()
        .partition(|row| row.state == ReservationState::Held);
    let page = REPORT_PAGE as usize;
    json!({
        "version": 1,
        "deployment": deployment,
        "limit": limit_json(&detail.view),
        "holders": holders.into_iter().map(holder_json).collect::<Vec<_>>(),
        "holds": holds.into_iter().map(holder_json).collect::<Vec<_>>(),
        "waiters": detail.waiters.iter().map(waiter_json).collect::<Vec<_>>(),
        // The lists are pages of the oldest; the counts cover everything.
        "more_holders": detail.holders.len() == page,
        "more_waiters": detail.waiters.len() == page,
    })
}

/// `waiting_on` of a task a claim leaves waiting for a named limit: the
/// limit and the `reason`. `slots`: its slots and each holder, with the
/// recovery command of a slot a hold retains. `rate`: the rate and the
/// time the next unit is admitted. `paused`: the pause and its end.
/// `None` for any other wait.
pub(crate) fn waiting_on(wait: &Wait) -> Option<Json> {
    let holder = |holder: &LimitHolder| {
        let mut out = json!({
            "run": holder.run,
            "task": holder.task,
            "epoch": holder.epoch,
            "state": if holder.held { "held" } else { "reserved" },
        });
        if holder.held {
            out["recover"] = recover(&holder.run, &holder.task).into();
        }
        out
    };
    match wait {
        Wait::Limit {
            limit,
            slots,
            held,
            holders,
        } => Some(json!({
            "limit": limit,
            "reason": "slots",
            "slots": slots,
            "held": held,
            "holders": holders.iter().map(holder).collect::<Vec<_>>(),
        })),
        Wait::LimitRate {
            limit,
            rate,
            interval_ms,
            burst,
            due_ms,
        } => Some(json!({
            "limit": limit,
            "reason": "rate",
            "rate": rate,
            "interval_ms": interval_ms,
            "burst": burst,
            "due_ms": due_ms,
        })),
        Wait::LimitPaused {
            limit,
            until_ms,
            paused_at_ms,
            reason,
        } => Some(json!({
            "limit": limit,
            "reason": "paused",
            "until_ms": until_ms,
            "paused_at_ms": paused_at_ms,
            "pause_reason": reason,
            "resume": format!("rflow limits resume {limit}"),
        })),
        _ => None,
    }
}

fn profile(profile: Option<Profile>) -> Result<Profile> {
    match profile {
        Some(profile) => Ok(profile),
        None => Profile::load(&Profile::locate(None, None)?),
    }
}

/// `count` operands; `--json` is accepted once, anywhere.
fn operands(args: Vec<OsString>, count: usize) -> Result<Vec<String>> {
    let mut out = Vec::new();
    let mut json_seen = false;
    for arg in args {
        let arg = arg.into_string().map_err(|_| Error::Usage)?;
        if arg == "--json" {
            if std::mem::replace(&mut json_seen, true) {
                return Err(Error::Usage);
            }
        } else if arg.starts_with("--") || out.len() == count {
            return Err(Error::Usage);
        } else {
            out.push(arg);
        }
    }
    if out.len() != count {
        return Err(Error::Usage);
    }
    Ok(out)
}

/// `NAME [--for DURATION] [--reason TEXT]` of `pause`; `--json` is
/// accepted once, anywhere.
fn pause_operands(args: Vec<OsString>) -> Result<(String, Option<i64>, Option<String>)> {
    let (mut name, mut for_ms, mut reason) = (None, None, None);
    let mut json_seen = false;
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        let arg = arg.into_string().map_err(|_| Error::Usage)?;
        let mut value = || {
            args.next()
                .and_then(|value| value.into_string().ok())
                .ok_or(Error::Usage)
        };
        match arg.as_str() {
            "--json" if !std::mem::replace(&mut json_seen, true) => {}
            "--for" if for_ms.is_none() => {
                let text = value()?;
                for_ms = Some(parse_duration_ms(&text).ok_or_else(|| {
                    refused(
                        LIMIT_INVALID,
                        format!(
                            "--for {text} is not a duration; give a number and a unit (ms, s, \
                             m, h or d), at most 30 days, such as 90s or 2h"
                        ),
                    )
                })?);
            }
            "--reason" if reason.is_none() => {
                let text = value()?;
                if !valid_reason(&text) {
                    return Err(refused(
                        LIMIT_INVALID,
                        format!(
                            "--reason must be one line of text, at most {MAX_REASON_BYTES} bytes"
                        ),
                    ));
                }
                reason = Some(text);
            }
            other if !other.starts_with("--") && name.is_none() => name = Some(arg),
            _ => return Err(Error::Usage),
        }
    }
    Ok((name.ok_or(Error::Usage)?, for_ms, reason))
}

fn unknown(name: &str) -> Error {
    refused(
        LIMIT_UNKNOWN,
        format!("no limit {name} in this deployment; see `rflow limits list`"),
    )
}

pub(super) fn command(args: Vec<OsString>) -> Result<u8> {
    let (chosen, mut args) = super::profile_args(args)?;
    if args.is_empty() {
        return Err(Error::Usage);
    }
    let verb = args.remove(0).into_string().map_err(|_| Error::Usage)?;
    let response = match verb.as_str() {
        "list" => {
            operands(args, 0)?;
            let profile = profile(chosen)?;
            let views = with_profile!(profile, |engine| engine
                .named_limits()
                .map_err(project_error))?;
            json!({
                "version": 1,
                "deployment": profile.describe(),
                "limits": views.iter().map(limit_json).collect::<Vec<_>>(),
            })
        }
        "show" => {
            let name = operands(args, 1)?.remove(0);
            let profile = profile(chosen)?;
            let detail = with_profile!(profile, |engine| engine
                .named_limit(&name)
                .map_err(project_error))?
            .ok_or_else(|| unknown(&name))?;
            detail_json(&detail, profile.describe())
        }
        "pause" | "resume" => {
            let (name, for_ms, reason) = if verb == "pause" {
                pause_operands(args)?
            } else {
                (operands(args, 1)?.remove(0), None, None)
            };
            let profile = profile(chosen)?;
            let view = with_profile!(profile, |engine| if verb == "pause" {
                engine.pause_limit(&name, for_ms, reason.as_deref())
            } else {
                engine.resume_limit(&name)
            }
            .map_err(project_error))?
            .ok_or_else(|| unknown(&name))?;
            json!({
                "version": 1,
                "deployment": profile.describe(),
                "limit": limit_json(&view),
            })
        }
        _ => return Err(Error::Usage),
    };
    write_response(&response)?;
    Ok(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(list: &[&str]) -> Vec<OsString> {
        list.iter().map(OsString::from).collect()
    }

    #[test]
    fn operands_take_names_and_one_json_flag() {
        assert_eq!(operands(args(&["db", "--json"]), 1).unwrap(), ["db"]);
        assert!(operands(args(&[]), 0).unwrap().is_empty());
        assert!(operands(args(&["db"]), 0).is_err());
        assert!(operands(args(&[]), 1).is_err());
        assert!(operands(args(&["--json", "--json"]), 0).is_err());
        assert!(operands(args(&["--limit", "3"]), 0).is_err());
    }

    #[test]
    fn a_held_slot_names_its_recovery_command() {
        let wait = Wait::Limit {
            limit: "db".into(),
            slots: 1,
            held: 1,
            holders: vec![LimitHolder {
                run: "r1".into(),
                task: "load".into(),
                epoch: 2,
                held: true,
            }],
        };
        let found = waiting_on(&wait).unwrap();
        assert_eq!(found["limit"], "db");
        assert_eq!(
            found["holders"][0]["recover"],
            "rflow recovery inspect --run r1 --task load"
        );
        assert_eq!(found["reason"], "slots");
        assert!(waiting_on(&Wait::LimitBusy).is_none());
    }

    #[test]
    fn a_rate_and_a_pause_name_their_time_and_the_resume_command() {
        let rate = waiting_on(&Wait::LimitRate {
            limit: "api".into(),
            rate: "1/2s".into(),
            interval_ms: 2_000,
            burst: 1,
            due_ms: 9_000,
        })
        .unwrap();
        assert_eq!(
            (&rate["reason"], &rate["rate"], &rate["due_ms"]),
            (&json!("rate"), &json!("1/2s"), &json!(9_000))
        );
        let paused = waiting_on(&Wait::LimitPaused {
            limit: "api".into(),
            until_ms: None,
            paused_at_ms: Some(5),
            reason: Some("quota".into()),
        })
        .unwrap();
        assert_eq!(paused["reason"], "paused");
        assert_eq!(paused["until_ms"], Json::Null);
        assert_eq!(paused["pause_reason"], "quota");
        assert_eq!(paused["resume"], "rflow limits resume api");
    }

    #[test]
    fn pause_takes_a_name_a_duration_and_a_reason() {
        assert_eq!(
            pause_operands(args(&["db", "--for", "90s", "--reason", "quota spent"])).unwrap(),
            ("db".into(), Some(90_000), Some("quota spent".into()))
        );
        assert_eq!(
            pause_operands(args(&["--json", "db"])).unwrap(),
            ("db".into(), None, None)
        );
        assert!(pause_operands(args(&[])).is_err());
        assert!(pause_operands(args(&["db", "other"])).is_err());
        assert!(pause_operands(args(&["db", "--for"])).is_err());
        assert!(pause_operands(args(&["db", "--for", "soon"])).is_err());
        assert!(pause_operands(args(&["db", "--for", "31d"])).is_err());
        assert!(pause_operands(args(&["db", "--reason", "two\nlines"])).is_err());
    }
}
