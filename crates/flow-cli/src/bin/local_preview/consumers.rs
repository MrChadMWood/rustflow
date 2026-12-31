//! `rflow consumers list|show|pending|reprocess|skip`: a deployment's
//! consumers (CAP-02), the versions of their assets they have consumed and
//! not yet consumed. Every answer is one JSON document; `--json` says so
//! explicitly.
//!
//! ```text
//! rflow consumers list [--after NAME] [--limit N]
//! rflow consumers show NAME [--limit N]
//! rflow consumers pending NAME [--limit N]
//! rflow consumers reprocess NAME
//! rflow consumers skip NAME [--limit N]
//! ```
//!
//! `reprocess` starts the consumer's next generation, in which every
//! retained version is pending again (a target rebuild); `skip` records the
//! oldest pending versions `skipped` (the gap) so they are no longer
//! delivered or kept for the consumer. Reading needs the deployment's read
//! role; `reprocess` and `skip` write.

use super::{Backend, PostgresStore, store_error};
use super::{Error, Profile, Result, engine_error, project_error, write_response};
use flow_engine::Engine;
use flow_engine::consumers::ConsumerStatus;
use flow_model::native_task::MAX_DISCOVERY_PAGE;
use flow_store_api::MaterializationRow;
use flow_store_api::consumers::{ApplicationRow, ConsumerRow};
use serde_json::{Value as Json, json};
use std::collections::BTreeMap;
use std::ffi::OsString;

/// The applications `show` and the versions `pending` and `skip` take by
/// default.
const PAGE: u32 = 20;

struct Args {
    positional: Vec<String>,
    values: BTreeMap<String, String>,
}

impl Args {
    fn limit(&mut self, default: u32, most: u32) -> Result<u32> {
        let limit = self
            .values
            .remove("--limit")
            .map(|text| text.parse::<u32>().map_err(|_| Error::Usage))
            .transpose()?
            .unwrap_or(default);
        if !(1..=most).contains(&limit) {
            return Err(Error::Usage);
        }
        Ok(limit)
    }
}

/// Exactly `count` positionals and `--flag VALUE` pairs, each flag in
/// `allowed` at most once; `--json` is accepted anywhere.
fn split(args: Vec<OsString>, allowed: &[&str], count: usize) -> Result<Args> {
    let mut out = Args {
        positional: Vec::new(),
        values: BTreeMap::new(),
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

fn consumer_json(row: &ConsumerRow) -> Json {
    json!({
        "name": row.name,
        "asset": row.asset,
        "task": row.task,
        "parameter": row.parameter,
        "generation": row.generation,
        "versions": row.versions.as_str(),
        "order": row.order.as_str(),
        "start_ms": row.start_ms,
        "limit": row.limit,
        "allow_empty": row.allow_empty,
        "sequence": row.sequence,
        "revision": row.revision,
        "created_at_ms": row.created_at_ms,
        "changed_at_ms": row.changed_at_ms,
    })
}

fn status_json(status: &ConsumerStatus) -> Json {
    let mut out = consumer_json(&status.row);
    out["pending"] = status.counts.pending.into();
    out["admitted"] = status.counts.admitted.into();
    out["confirmed"] = status.counts.confirmed.into();
    out["skipped"] = status.counts.skipped.into();
    out
}

fn application_json(row: &ApplicationRow) -> Json {
    json!({
        "asset": row.asset,
        "partition": row.partition,
        "commit": row.commit,
        "slot": row.slot,
        "accepted_at_ms": row.version_at_ms,
        "state": row.state.as_str(),
        "reason": row.reason,
        "run": row.run,
        "task": row.task,
        "epoch": row.epoch,
        "operation": row.operation,
        "sequence": row.sequence,
        "admitted_at_ms": row.admitted_at_ms,
        "decided_at_ms": row.decided_at_ms,
        "confirmed_commit": row.confirmed_commit,
        "changed_rows": row.changed_rows,
        "receipt": row.receipt,
    })
}

fn version_json(row: &MaterializationRow) -> Json {
    json!({
        "asset": row.asset,
        "partition": row.partition,
        "commit": row.commit,
        "slot": row.slot,
        "run": row.run,
        "accepted_at_ms": row.accepted_at_ms,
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
            let mut args = split(args, &["--after", "--limit"], 0)?;
            let after = args.values.remove("--after");
            let limit = args.limit(MAX_DISCOVERY_PAGE, MAX_DISCOVERY_PAGE)?;
            let profile = profile(chosen)?;
            let rows = with_profile!(profile, |engine| engine
                .consumers(after.as_deref(), limit)
                .map_err(project_error))?;
            json!({
                "version": 1,
                "deployment": profile.describe(),
                "consumers": rows.iter().map(status_json).collect::<Vec<_>>(),
                "next_after": (rows.len() == limit as usize)
                    .then(|| rows.last().map(|row| row.row.name.clone())).flatten(),
            })
        }
        "show" => {
            let mut args = split(args, &["--limit"], 1)?;
            let name = args.positional.remove(0);
            let limit = args.limit(PAGE, 1000)?;
            let profile = profile(chosen)?;
            let (status, applications) = with_profile!(profile, |engine| engine
                .consumer(&name, limit)
                .map_err(project_error))?;
            json!({
                "version": 1,
                "deployment": profile.describe(),
                "consumer": status_json(&status),
                "applications": applications.iter().map(application_json).collect::<Vec<_>>(),
            })
        }
        "pending" => {
            let mut args = split(args, &["--limit"], 1)?;
            let name = args.positional.remove(0);
            let limit = args.limit(PAGE, 1000)?;
            let profile = profile(chosen)?;
            let rows = with_profile!(profile, |engine| engine
                .consumer_pending(&name, limit)
                .map_err(project_error))?;
            json!({
                "version": 1,
                "deployment": profile.describe(),
                "consumer": name,
                "pending": rows.iter().map(version_json).collect::<Vec<_>>(),
            })
        }
        "reprocess" => {
            let args = split(args, &[], 1)?;
            let name = &args.positional[0];
            let profile = profile(chosen)?;
            let row = with_profile!(profile, |engine| engine
                .reprocess_consumer(name)
                .map_err(project_error))?;
            json!({
                "version": 1,
                "deployment": profile.describe(),
                "consumer": consumer_json(&row),
            })
        }
        "skip" => {
            let mut args = split(args, &["--limit"], 1)?;
            let name = args.positional.remove(0);
            let limit = args.limit(1, flow_store_api::consumers::MAX_LIMIT as u32)?;
            let profile = profile(chosen)?;
            let skipped = with_profile!(profile, |engine| engine
                .skip_consumer(&name, limit)
                .map_err(project_error))?;
            json!({
                "version": 1,
                "deployment": profile.describe(),
                "consumer": skipped.consumer,
                "generation": skipped.generation,
                "skipped": skipped.versions.iter().map(application_json).collect::<Vec<_>>(),
                "pending": skipped.pending,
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
    fn split_takes_one_name_and_a_bounded_limit() {
        let mut parsed =
            split(args(&["a.b.c", "--json", "--limit", "3"]), &["--limit"], 1).unwrap();
        assert_eq!(parsed.positional, ["a.b.c"]);
        assert_eq!(parsed.limit(PAGE, 10).unwrap(), 3);
        assert!(split(args(&[]), &[], 1).is_err());
        assert!(split(args(&["a", "b"]), &[], 1).is_err());
        assert!(split(args(&["a", "--after", "x"]), &["--limit"], 1).is_err());
        let mut zero = split(args(&["a", "--limit", "0"]), &["--limit"], 1).unwrap();
        assert!(zero.limit(PAGE, 10).is_err());
    }
}
