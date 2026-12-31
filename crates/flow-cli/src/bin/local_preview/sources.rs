//! `rflow sources list|show|polls|reset`: a deployment's sources, the polls
//! each accepted and the operator's reset (CAP-01). Every answer is one
//! JSON document; `--json` says so explicitly.
//!
//! ```text
//! rflow sources list [--after NAME] [--limit N]
//! rflow sources show NAME [--polls N]
//! rflow sources polls NAME [--before REVISION] [--limit N]
//! rflow sources reset NAME (--cursor TEXT | --clear) --expect-revision N
//!     [--actor NAME] [--reason TEXT]
//! ```
//!
//! Reading needs the deployment's read role; a reset writes, so it needs a
//! login that may write (the runtime role, or the schema owner).

use super::{Backend, PostgresStore, store_error};
use super::{Error, Profile, Result, engine_error, project_error, refused, write_response};
use flow_engine::Engine;
use flow_engine::sources::{MAX_POLL_PAGE, ResetRequest, SOURCE_UNKNOWN, SourceView};
use flow_store_api::sources::{SourcePollRow, SourceRow};
use serde_json::{Value as Json, json};
use std::collections::BTreeMap;
use std::ffi::OsString;

/// The polls `show` prints by default, and `list` and `polls` page by.
const SHOW_POLLS: u32 = 10;
const PAGE: u32 = 100;

struct Args {
    positional: Vec<String>,
    values: BTreeMap<String, String>,
    clear: bool,
}

impl Args {
    fn number<T: std::str::FromStr>(&mut self, flag: &str) -> Result<Option<T>> {
        self.values
            .remove(flag)
            .map(|text| text.parse::<T>().map_err(|_| Error::Usage))
            .transpose()
    }
}

/// Exactly `count` positionals and `--flag VALUE` pairs, each flag in
/// `allowed` at most once; `--json` is accepted anywhere, `--clear` where
/// `clear` allows it.
fn split(args: Vec<OsString>, allowed: &[&str], count: usize, clear: bool) -> Result<Args> {
    let mut out = Args {
        positional: Vec::new(),
        values: BTreeMap::new(),
        clear: false,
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
        if arg == "--clear" && clear {
            if std::mem::replace(&mut out.clear, true) {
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
        let value = args.next().transpose()?.ok_or(Error::Usage)?;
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

fn page(limit: Option<u32>, default: u32) -> Result<u32> {
    let limit = limit.unwrap_or(default);
    if (1..=MAX_POLL_PAGE).contains(&limit) {
        Ok(limit)
    } else {
        Err(Error::Usage)
    }
}

/// A stored JSON document as JSON (its text when it is not).
fn document(text: Option<&str>) -> Json {
    text.map_or(Json::Null, |text| {
        serde_json::from_str(text).unwrap_or_else(|_| text.into())
    })
}

fn source_json(row: &SourceRow) -> Json {
    json!({
        "name": row.name,
        "revision": row.revision,
        "cursor": row.cursor,
        "flow": row.flow,
        "task": row.task,
        "schema_digest": row.schema_digest,
        "created_at_ms": row.created_at_ms,
        "changed_at_ms": row.changed_at_ms,
    })
}

fn poll_json(row: &SourcePollRow) -> Json {
    json!({
        "revision": row.revision,
        "coverage": row.coverage.as_str(),
        "commit": row.commit,
        "run": row.run,
        "task": row.task,
        "epoch": row.epoch,
        "cursor": row.cursor,
        "range": document(row.range.as_deref()),
        "gap": document(row.gap.as_deref()),
        "schema_digest": row.schema_digest,
        "schema_changed": row.schema_changed,
        "landed": row.landed,
        "actor": row.actor,
        "reason": row.reason,
        "accepted_at_ms": row.accepted_at_ms,
    })
}

fn view_json(view: &SourceView, deployment: Json) -> Json {
    json!({
        "version": 1,
        "deployment": deployment,
        "source": source_json(&view.row),
        "schema": document(view.schema.as_deref()),
        "polls": view.polls.iter().map(poll_json).collect::<Vec<_>>(),
    })
}

fn unknown(name: &str) -> Error {
    refused(
        SOURCE_UNKNOWN,
        format!("no source {name} in this deployment; see `rflow sources list`"),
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
            let mut args = split(args, &["--after", "--limit"], 0, false)?;
            let after = args.values.remove("--after");
            let limit = page(args.number("--limit")?, PAGE)?;
            let profile = profile(chosen)?;
            let rows = with_profile!(profile, |engine| engine
                .list_sources(after.as_deref(), limit)
                .map_err(project_error))?;
            json!({
                "version": 1,
                "deployment": profile.describe(),
                "sources": rows.iter().map(source_json).collect::<Vec<_>>(),
                "next_after": (rows.len() == limit as usize)
                    .then(|| rows.last().map(|row| row.name.clone())).flatten(),
            })
        }
        "show" => {
            let mut args = split(args, &["--polls"], 1, false)?;
            let name = args.positional.remove(0);
            let polls = page(args.number("--polls")?, SHOW_POLLS)?;
            let profile = profile(chosen)?;
            let view = with_profile!(profile, |engine| engine
                .show_source(&name, polls)
                .map_err(project_error))?
            .ok_or_else(|| unknown(&name))?;
            view_json(&view, profile.describe())
        }
        "polls" => {
            let mut args = split(args, &["--before", "--limit"], 1, false)?;
            let name = args.positional.remove(0);
            let before = args.number::<i64>("--before")?;
            let limit = page(args.number("--limit")?, PAGE)?;
            let profile = profile(chosen)?;
            let polls = with_profile!(profile, |engine| engine
                .source_polls(&name, before, limit)
                .map_err(project_error))?
            .ok_or_else(|| unknown(&name))?;
            json!({
                "version": 1,
                "deployment": profile.describe(),
                "source": name,
                "polls": polls.iter().map(poll_json).collect::<Vec<_>>(),
                "next_before": (polls.len() == limit as usize)
                    .then(|| polls.last().map(|row| row.revision)).flatten(),
            })
        }
        "reset" => {
            let mut args = split(
                args,
                &["--cursor", "--expect-revision", "--actor", "--reason"],
                1,
                true,
            )?;
            let name = args.positional.remove(0);
            let cursor = args.values.remove("--cursor");
            // Exactly one of a new cursor or `--clear` (no cursor).
            if cursor.is_some() == args.clear {
                return Err(Error::Usage);
            }
            let expect_revision = args
                .number::<i64>("--expect-revision")?
                .ok_or(Error::Usage)?;
            let request = ResetRequest {
                name: name.clone(),
                cursor,
                expect_revision,
                actor: args
                    .values
                    .remove("--actor")
                    .unwrap_or_else(|| "operator".to_owned()),
                reason: args.values.remove("--reason"),
            };
            let profile = profile(chosen)?;
            let poll = with_profile!(profile, |engine| engine
                .reset_source(&request)
                .map_err(reset_error))?;
            json!({
                "version": 1,
                "deployment": profile.describe(),
                "source": name,
                "poll": poll_json(&poll),
            })
        }
        _ => return Err(Error::Usage),
    };
    write_response(&response)?;
    Ok(0)
}

/// A refused reset: an inactive deployment as every write names it, every
/// other refusal by its code.
fn reset_error(error: flow_engine::Error) -> Error {
    match error {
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
    fn split_takes_operands_flags_and_the_clear_switch() {
        let parsed = split(
            args(&["orders", "--json", "--clear", "--expect-revision", "3"]),
            &["--expect-revision"],
            1,
            true,
        )
        .unwrap();
        assert_eq!(parsed.positional, ["orders"]);
        assert!(parsed.clear);
        assert_eq!(parsed.values["--expect-revision"], "3");
        assert!(split(args(&["--clear"]), &[], 0, false).is_err());
        assert!(split(args(&[]), &[], 1, false).is_err());
        assert!(split(args(&["a", "b"]), &[], 1, false).is_err());
        assert!(split(args(&["a", "--polls"]), &["--polls"], 1, false).is_err());
    }

    #[test]
    fn pages_are_bounded() {
        assert_eq!(page(None, 10).unwrap(), 10);
        assert!(page(Some(0), 10).is_err());
        assert!(page(Some(MAX_POLL_PAGE + 1), 10).is_err());
    }
}
