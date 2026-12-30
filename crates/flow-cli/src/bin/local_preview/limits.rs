//! `rflow limits list|show`: a deployment's named limits, who holds their
//! slots and who waits (R32-M4-02). Every answer is one JSON document;
//! `--json` says so explicitly.
//!
//! ```text
//! rflow limits list
//! rflow limits show NAME
//! ```
//!
//! A limit is declared in the project file (`limits:`) and written by
//! `rflow project apply`; these commands only read. `rflow limits native`
//! is the engine's size-limit table, answered without a deployment.

use super::{Backend, PostgresStore, store_error};
use super::{Error, Profile, Result, engine_error, project_error, refused, write_response};
use flow_engine::limits::{LIMIT_UNKNOWN, LimitDetail, LimitView, REPORT_PAGE};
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
/// limit, its slots and each holder, with the recovery command of a slot
/// a hold retains. `None` for any other wait.
pub(crate) fn waiting_on(wait: &Wait) -> Option<Json> {
    let Wait::Limit {
        limit,
        slots,
        held,
        holders,
    } = wait
    else {
        return None;
    };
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
    Some(json!({
        "limit": limit,
        "slots": slots,
        "held": held,
        "holders": holders.iter().map(holder).collect::<Vec<_>>(),
    }))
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
            .ok_or_else(|| {
                refused(
                    LIMIT_UNKNOWN,
                    format!("no limit {name} in this deployment; see `rflow limits list`"),
                )
            })?;
            detail_json(&detail, profile.describe())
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
        assert!(waiting_on(&Wait::LimitBusy).is_none());
    }
}
