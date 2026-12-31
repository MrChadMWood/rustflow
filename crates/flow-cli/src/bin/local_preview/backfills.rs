//! `rflow backfills create|list|show|pause|resume|cancel|repair`: the
//! operator commands of backfill campaigns (AU-07). Every answer is one
//! JSON document; `--json` says so explicitly.
//!
//! ```text
//! rflow backfills create FLOW (--schedule S | --every DURATION) --from A --to B
//!                             [--reprocess missing|failed|all] [--order any|sequential]
//!                             [--on-failure wait|skip|fail] [--max-active N] [--batch N]
//!                             [--name NAME]
//! rflow backfills create FLOW --keys FILE [...]
//! rflow backfills create FLOW (--partitions [DOMAIN=](FIRST..LAST|all) | --partition [DOMAIN=]KEY...)
//!                             [--chunk N] [--asset K]... [--reprocess missing|failed|stale|all] [...]
//! rflow backfills list [--after NAME] [--limit N]
//! rflow backfills show NAME [--after KEY] [--limit N]
//! rflow backfills wait NAME [worker options]    (the Python CLI runs a worker)
//! rflow backfills pause|resume NAME
//! rflow backfills cancel NAME --reason TEXT [--runs]
//! rflow backfills repair NAME KEY
//! ```

use super::{Backend, PostgresStore, store_error};
use super::{Error, Profile, Result, engine_error, project_error, refused, write_response};
use flow_core::slices::Selection;
use flow_engine::Engine;
use flow_engine::automation::admit::{Coverage, OnFailure, Order};
use flow_engine::automation::backfill::{
    self, BACKFILL_INVALID, BACKFILL_NOT_FOUND, BackfillSpec, Membership, Outcome, Reprocess,
};
use flow_engine::automation::slices::SliceCoverage;
use flow_model::native_task::{MAX_DISCOVERY_PAGE, valid_key};
use flow_store_api::{AutomationKind, AutomationRow};
use serde_json::{Value as Json, json};
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::PathBuf;

/// The largest `--keys` file read.
const MAX_KEYS_BYTES: u64 = 256 << 20;

/// Flags that take no value.
const SWITCHES: &[&str] = &["--json", "--runs"];
/// Flags that may repeat, taken before [`split`].
const REPEATED: &[&str] = &["--partition", "--asset"];

struct Args {
    positional: Vec<String>,
    values: BTreeMap<String, String>,
    switches: Vec<String>,
    /// Each value of a [`REPEATED`] flag, in order.
    repeated: Vec<(String, String)>,
}

impl Args {
    fn take(&mut self, flag: &str) -> Option<String> {
        self.values.remove(flag)
    }

    fn number(&mut self, flag: &str) -> Result<Option<u32>> {
        self.take(flag)
            .map(|text| text.parse::<u32>().map_err(|_| Error::Usage))
            .transpose()
    }

    fn switch(&self, flag: &str) -> bool {
        self.switches.iter().any(|seen| seen == flag)
    }

    fn all(&self, flag: &str) -> Vec<String> {
        self.repeated
            .iter()
            .filter(|(seen, _)| seen == flag)
            .map(|(_, value)| value.clone())
            .collect()
    }
}

/// Split the command line into positionals, `--flag VALUE` pairs and
/// switches. Every flag must be in `allowed`, at most once.
fn split(args: Vec<OsString>, allowed: &[&str], positionals: usize) -> Result<Args> {
    let mut out = Args {
        positional: Vec::new(),
        values: BTreeMap::new(),
        switches: Vec::new(),
        repeated: Vec::new(),
    };
    let mut args = args
        .into_iter()
        .map(|arg| arg.into_string().map_err(|_| Error::Usage));
    while let Some(arg) = args.next().transpose()? {
        if !arg.starts_with("--") {
            if out.positional.len() == positionals {
                return Err(Error::Usage);
            }
            out.positional.push(arg);
            continue;
        }
        if !allowed.contains(&arg.as_str()) && !SWITCHES.contains(&arg.as_str()) {
            return Err(Error::Usage);
        }
        if SWITCHES.contains(&arg.as_str()) {
            if !allowed.contains(&arg.as_str()) && arg != "--json" {
                return Err(Error::Usage);
            }
            if out.switches.contains(&arg) {
                return Err(Error::Usage);
            }
            out.switches.push(arg);
            continue;
        }
        let value = args
            .next()
            .transpose()?
            .filter(|value| !value.is_empty())
            .ok_or(Error::Usage)?;
        if REPEATED.contains(&arg.as_str()) {
            if out
                .repeated
                .iter()
                .any(|seen| seen.0 == arg && seen.1 == value)
            {
                return Err(Error::Usage);
            }
            out.repeated.push((arg, value));
            continue;
        }
        if out.values.insert(arg, value).is_some() {
            return Err(Error::Usage);
        }
    }
    if out.positional.len() != positionals {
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

fn instant(flag: &str, text: &str) -> Result<i64> {
    backfill::parse_instant(text).ok_or_else(|| {
        refused(
            BACKFILL_INVALID,
            format!("{flag} {text:?} is not a date (YYYY-MM-DD) or an RFC 3339 UTC instant"),
        )
    })
}

fn invalid(message: impl std::fmt::Display) -> Error {
    refused(BACKFILL_INVALID, message)
}

/// `--keys FILE`: one key per line; blank lines and `#` comments skipped.
fn keys(path: &str) -> Result<Vec<String>> {
    use std::io::Read;
    let path = std::env::current_dir()
        .map_err(|_| Error::Usage)?
        .join(PathBuf::from(path));
    let mut text = String::new();
    std::fs::File::open(&path)
        .and_then(|file| file.take(MAX_KEYS_BYTES + 1).read_to_string(&mut text))
        .map_err(|_| invalid(format!("cannot read --keys {}", path.display())))?;
    if text.len() as u64 > MAX_KEYS_BYTES {
        return Err(invalid("the --keys file is too large"));
    }
    Ok(text
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .map(str::to_owned)
        .collect())
}

fn create_spec(args: &mut Args) -> Result<BackfillSpec> {
    let flow = args.positional[0].clone();
    let range = |args: &mut Args| -> Result<(i64, i64)> {
        let from = args.take("--from").ok_or(Error::Usage)?;
        let to = args.take("--to").ok_or(Error::Usage)?;
        Ok((instant("--from", &from)?, instant("--to", &to)?))
    };
    let partitions = partitions(args)?;
    let membership = match (
        args.take("--schedule"),
        args.take("--every"),
        args.take("--keys"),
    ) {
        _ if partitions.is_some() => {
            if ["--schedule", "--every", "--keys", "--from", "--to"]
                .iter()
                .any(|flag| args.values.contains_key(*flag))
            {
                return Err(invalid(
                    "--partitions takes no --schedule, --every, --keys, --from or --to",
                ));
            }
            partitions.expect("checked")
        }
        (Some(schedule), None, None) => {
            let (from_ms, to_ms) = range(args)?;
            Membership::Schedule {
                schedule,
                from_ms,
                to_ms,
            }
        }
        (None, Some(every), None) => {
            let every_ms = flow_engine::project::duration_ms(&every)
                .flatten()
                .ok_or_else(|| invalid(format!("--every {every:?} is not a duration")))?;
            let (from_ms, to_ms) = range(args)?;
            Membership::Every {
                every_ms,
                from_ms,
                to_ms,
            }
        }
        (None, None, Some(file)) => {
            if args.values.contains_key("--from") || args.values.contains_key("--to") {
                return Err(invalid("--keys takes no --from or --to"));
            }
            Membership::Keys(keys(&file)?)
        }
        _ => {
            return Err(invalid(
                "give one of --schedule S, --every DURATION, --keys FILE or --partitions SPAN",
            ));
        }
    };
    let mut spec = BackfillSpec::operator(&flow, membership);
    spec.name = args.take("--name");
    spec.reprocess = args
        .take("--reprocess")
        .map(|text| {
            Reprocess::parse(&text)
                .ok_or_else(|| invalid("--reprocess is one of missing, failed, stale or all"))
        })
        .transpose()?;
    spec.order = args
        .take("--order")
        .map(|text| Order::parse(&text).ok_or_else(|| invalid("--order is any or sequential")))
        .transpose()?;
    spec.on_failure = args
        .take("--on-failure")
        .map(|text| {
            OnFailure::parse(&text).ok_or_else(|| invalid("--on-failure is wait, skip or fail"))
        })
        .transpose()?;
    spec.max_active = args.number("--max-active")?;
    spec.batch = args.number("--batch")?;
    Ok(spec)
}

/// `--partitions [DOMAIN=](FIRST..LAST|all)`, or `--partition
/// [DOMAIN=]KEY` repeated, with `--chunk N` and each `--asset K`: a
/// partition membership; `None` without either partition flag.
fn partitions(args: &mut Args) -> Result<Option<Membership>> {
    let span = args.take("--partitions");
    let keys = args.all("--partition");
    let chunk = args.number("--chunk")?;
    let assets = args.all("--asset");
    let split = |value: &str| -> Result<(Option<String>, String)> {
        match value.split_once('=') {
            Some((domain, rest)) if !domain.is_empty() && !rest.is_empty() => {
                Ok((Some(domain.to_owned()), rest.to_owned()))
            }
            Some(_) => Err(invalid(format!("{value}: name DOMAIN=SPAN or SPAN"))),
            None => Ok((None, value.to_owned())),
        }
    };
    let (domain, selection) = match (span, keys.is_empty()) {
        (None, true) => {
            if chunk.is_some() || !assets.is_empty() {
                return Err(invalid("--chunk and --asset are for --partitions"));
            }
            return Ok(None);
        }
        (Some(_), false) => return Err(invalid("give --partitions or --partition, not both")),
        (Some(span), true) => {
            let (domain, rest) = split(&span)?;
            let selection = if rest == "all" {
                Selection::All
            } else {
                match rest.split_once("..") {
                    Some((first, last)) if !first.is_empty() && !last.is_empty() => {
                        Selection::range(first, last)
                    }
                    _ => {
                        return Err(invalid(format!(
                            "--partitions {span}: name FIRST..LAST or all"
                        )));
                    }
                }
            };
            (domain, selection)
        }
        (None, false) => {
            let mut domain: Option<Option<String>> = None;
            let mut listed = Vec::new();
            for value in &keys {
                let (named, key) = split(value)?;
                if domain.as_ref().is_some_and(|seen| *seen != named) {
                    return Err(invalid("every --partition names the same domain"));
                }
                domain = Some(named);
                listed.push(key);
            }
            (domain.flatten(), Selection::keys(listed))
        }
    };
    Ok(Some(Membership::Partitions {
        domain,
        selection,
        chunk,
        assets,
    }))
}

/// The values a backfill was created with, by path.
fn values(row: &AutomationRow) -> Json {
    let stored: Json = serde_json::from_str(&row.document).unwrap_or(Json::Null);
    let mut out = serde_json::Map::new();
    for value in stored.as_array().into_iter().flatten() {
        if let (Some(path), Some(text)) = (value["path"].as_str(), value.get("value"))
            && path != "membership.definition"
        {
            out.insert(path.to_owned(), text.clone());
        }
    }
    Json::Object(out)
}

fn summary(row: &AutomationRow) -> Json {
    let definition = backfill::definition(&row.document).ok();
    let cursor = row.cursor.as_deref().and_then(backfill::Cursor::parse);
    json!({
        "name": row.name,
        "flow": row.flow,
        "state": row.state.as_str(),
        "sealed": row.cursor.is_some(),
        "started_by": definition.as_ref().map(|d| d.started_by.clone()),
        "revision": row.pinned_revision,
        "consumed": cursor.as_ref().map(|c| c.consumed),
        "last": cursor.as_ref().and_then(|c| c.last.clone()),
        "cancel": cursor.and_then(|c| c.cancel),
        "due_at_ms": row.due_at_ms,
        "paused_at_ms": row.paused_at_ms,
        "last_evaluated_at_ms": row.last_evaluated_at_ms,
        "last_result": row.last_result.map(|result| result.as_str()),
        "changed_at_ms": row.changed_at_ms,
        "values": values(row),
    })
}

fn coverage(coverage: &Coverage) -> Json {
    json!({
        "requests": coverage.requests,
        "admitted": coverage.admitted(),
        "pending": coverage.pending,
        "running": coverage.running,
        "succeeded": coverage.succeeded,
        "failed": coverage.failed,
        "cancelled": coverage.cancelled,
        "skipped": coverage.skipped,
        "materialized": coverage.materialized,
        "checked": coverage.checked,
    })
}

/// A partition campaign's coverage by slice.
fn slice_coverage(slices: &SliceCoverage) -> Json {
    json!({
        "domain": slices.domain,
        "revision": slices.revision,
        "chunk": slices.chunk,
        "requested": slices.requested,
        "pending": slices.pending,
        "running": slices.running,
        "succeeded": slices.succeeded,
        "failed": slices.failed,
        "cancelled": slices.cancelled,
        "skipped": slices.skipped,
        "materialized": slices.materialized,
        "empty": slices.empty,
        "not_run": slices.not_run,
    })
}

/// Where the campaign stands: `{"result": R, "waiting_on": KEY|null}`,
/// `R` one of `running`, `waiting` (behind the failed member `waiting_on`,
/// `on-failure: wait`), `unsealed`, `paused`, `succeeded`, `failed` or
/// `cancelled`.
fn outcome(outcome: &Outcome) -> Json {
    json!({
        "result": outcome.as_str(),
        "ended": outcome.ended(),
        "waiting_on": match outcome {
            Outcome::Waiting { key } => Some(key.clone()),
            _ => None,
        },
    })
}

fn not_found(name: &str) -> Error {
    refused(
        BACKFILL_NOT_FOUND,
        format!("no backfill {name} in this deployment"),
    )
}

/// `rflow backfills …` after the verb `backfills`.
pub(super) fn command(args: Vec<OsString>) -> Result<u8> {
    let (chosen, mut args) = super::profile_args(args)?;
    if args.is_empty() {
        return Err(Error::Usage);
    }
    let verb = args.remove(0).into_string().map_err(|_| Error::Usage)?;
    let response = match verb.as_str() {
        "create" => {
            let mut args = split(
                args,
                &[
                    "--schedule",
                    "--every",
                    "--keys",
                    "--from",
                    "--to",
                    "--reprocess",
                    "--order",
                    "--on-failure",
                    "--max-active",
                    "--batch",
                    "--name",
                    "--partitions",
                    "--partition",
                    "--chunk",
                    "--asset",
                ],
                1,
            )?;
            let spec = create_spec(&mut args)?;
            if !args.values.is_empty() {
                return Err(Error::Usage);
            }
            let profile = profile(chosen)?;
            let (created, row) = with_profile!(profile, |engine| {
                let created = engine.create_backfill(&spec).map_err(project_error)?;
                let row = load(engine, &created.name)?;
                Ok((created, row))
            })?;
            json!({
                "version": 1,
                "deployment": profile.describe(),
                "created": !created.replayed,
                "members_written": created.members_written,
                "backfill": summary(&row),
            })
        }
        "list" => {
            let mut args = split(args, &["--after", "--limit"], 0)?;
            let after = args.take("--after");
            let limit = args.number("--limit")?.unwrap_or(MAX_DISCOVERY_PAGE);
            let profile = profile(chosen)?;
            let rows = with_profile!(profile, |engine| engine
                .list_automations(AutomationKind::Backfill, after.as_deref(), limit)
                .map_err(project_error))?;
            json!({
                "version": 1,
                "deployment": profile.describe(),
                "backfills": rows.iter().map(summary).collect::<Vec<_>>(),
                "next_after": (rows.len() == limit as usize)
                    .then(|| rows.last().map(|row| row.name.clone())).flatten(),
            })
        }
        "show" => {
            let mut args = split(args, &["--after", "--limit"], 1)?;
            let name = args.positional[0].clone();
            let after = args.take("--after");
            let limit = args.number("--limit")?.unwrap_or(20);
            let profile = profile(chosen)?;
            let view = with_profile!(profile, |engine| engine
                .show_backfill(&name, after.as_deref(), limit)
                .map_err(project_error))?
            .ok_or_else(|| not_found(&name))?;
            let mut response = super::project::automation_view_json(&view.view);
            let object = response.as_object_mut().ok_or(Error::Contract)?;
            object.remove("schedule");
            object.insert("backfill".into(), summary(&view.view.row));
            object.insert("coverage".into(), coverage(&view.coverage));
            object.insert("outcome".into(), outcome(&view.outcome));
            if let Some(slices) = &view.slices {
                object.insert("slices".into(), slice_coverage(slices));
            }
            object.insert("deployment".into(), profile.describe());
            response
        }
        "pause" | "resume" => {
            let args = split(args, &[], 1)?;
            let name = args.positional[0].clone();
            let profile = profile(chosen)?;
            let row = with_profile!(profile, |engine| if verb == "pause" {
                engine.pause_backfill(&name)
            } else {
                engine.resume_backfill(&name)
            }
            .map_err(project_error))?;
            json!({
                "version": 1,
                "deployment": profile.describe(),
                "backfill": summary(&row),
            })
        }
        "cancel" => {
            let mut args = split(args, &["--reason", "--runs"], 1)?;
            let name = args.positional[0].clone();
            let reason = args.take("--reason").ok_or_else(|| {
                invalid("--reason is required: say why the backfill is cancelled")
            })?;
            let runs = args.switch("--runs");
            let profile = profile(chosen)?;
            let cancelled = with_profile!(profile, |engine| engine
                .cancel_backfill(&name, runs, &reason)
                .map_err(project_error))?;
            json!({
                "version": 1,
                "deployment": profile.describe(),
                "replayed": cancelled.replayed,
                "skipped": cancelled.skipped,
                "runs": cancelled.runs.iter().map(|(run, cancellation)| json!({
                    "run": run,
                    "tasks": cancellation.tasks.len(),
                })).collect::<Vec<_>>(),
                "backfill": summary(&cancelled.row),
            })
        }
        "repair" => {
            let args = split(args, &[], 2)?;
            let (name, key) = (args.positional[0].clone(), args.positional[1].clone());
            if !valid_key(&key) {
                return Err(Error::Usage);
            }
            let profile = profile(chosen)?;
            let repaired = with_profile!(profile, |engine| engine
                .repair_backfill(&name, &key)
                .map_err(project_error))?;
            json!({
                "version": 1,
                "deployment": profile.describe(),
                "backfill": name,
                "key": key,
                "parent": repaired.parent,
                "run": repaired.run,
                "replayed": repaired.replayed,
            })
        }
        _ => return Err(Error::Usage),
    };
    write_response(&response)?;
    Ok(0)
}

fn load<S: flow_store_api::Store>(engine: &mut Engine<S>, name: &str) -> Result<AutomationRow> {
    engine
        .show_automation(name, None, 1)
        .map_err(project_error)?
        .map(|view| view.row)
        .ok_or_else(|| not_found(name))
}
