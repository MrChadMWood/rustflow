//! `rflow partitions list|show|add|retire|status`: a deployment's
//! partition domains, the membership of its dynamic ones (PT-05) and the
//! status of an asset's slices (PT-07). Every answer is one JSON document;
//! `--json` says so explicitly.
//!
//! ```text
//! rflow partitions list [--after NAME] [--limit N]
//! rflow partitions list (--domain D | --asset K) [--revision N] [--after KEY] [--limit N]
//! rflow partitions show DOMAIN [--revision N]
//! rflow partitions add DOMAIN KEY...
//! rflow partitions retire DOMAIN KEY... --reason TEXT
//! rflow partitions status ASSET [--partition KEY | --partitions FIRST..LAST | --last N]
//!     [--only missing|empty|current|stale|in-progress|unknown] [--after KEY] [--limit N]
//! ```

use super::{Backend, PostgresStore, store_error};
use super::{Error, Profile, Result, engine_error, project_error, refused, write_response};
use flow_engine::Engine;
use flow_engine::partition::status::{AssetStatus, Span, Status, StatusQuery};
use flow_engine::partition_domains::{
    DomainKeys, DomainView, MAX_MEMBERSHIP_KEYS, MembershipChanged, PARTITION_DOMAIN_UNKNOWN,
};
use flow_model::native_task::MAX_DISCOVERY_PAGE;
use flow_store_api::partitions::{MAX_RETIRED_REASON_BYTES, PartitionDomainRow};
use serde_json::{Value as Json, json};
use std::collections::BTreeMap;
use std::ffi::OsString;

/// The keys `show` prints; `list --domain D --after KEY` pages the rest.
const SHOW_KEYS: u32 = 20;

struct Args {
    positional: Vec<String>,
    values: BTreeMap<String, String>,
}

impl Args {
    fn number<T: std::str::FromStr>(&mut self, flag: &str) -> Result<Option<T>> {
        self.values
            .remove(flag)
            .map(|text| text.parse::<T>().map_err(|_| Error::Usage))
            .transpose()
    }
}

/// Positionals (`min` or more, at most `max`) and `--flag VALUE` pairs,
/// each flag in `allowed` at most once; `--json` is accepted anywhere.
fn split(args: Vec<OsString>, allowed: &[&str], min: usize, max: usize) -> Result<Args> {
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
            if out.positional.len() == max {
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
    if out.positional.len() < min {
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

fn not_found(name: &str) -> Error {
    refused(
        PARTITION_DOMAIN_UNKNOWN,
        format!("no partition domain {name} in this deployment"),
    )
}

/// A domain's row.
fn domain_json(row: &PartitionDomainRow) -> Json {
    json!({
        "name": row.name,
        "kind": row.kind.as_str(),
        "state": row.state.as_str(),
        "revision": row.revision,
        "digest": row.digest,
        "managed_by": row.managed_by,
        "changed_generation": row.changed_generation,
        "changed_at_ms": row.changed_at_ms,
    })
}

fn view_json(view: &DomainView, deployment: Json) -> Result<Json> {
    let definition: Json =
        serde_json::from_str(&view.definition.document).map_err(|_| Error::Contract)?;
    let keys = match &view.keys {
        DomainKeys::Members(members) => members
            .iter()
            .map(|member| {
                let mut out = json!({
                    "key": member.key,
                    "ordinal": member.ordinal,
                    "added_revision": member.added_revision,
                    "added_at_ms": member.added_at_ms,
                    "source": member.source,
                });
                // A key read at a revision before it was retired.
                if let Some(retired) = member.retired_revision {
                    out["retired_revision"] = json!(retired);
                    out["retired_at_ms"] = json!(member.retired_at_ms);
                    out["retired_reason"] = json!(member.retired_reason);
                }
                out
            })
            .collect(),
        DomainKeys::Windows(windows) => windows
            .iter()
            .map(|(key, window)| {
                json!({"key": key, "start_s": window.start_s, "end_s": window.end_s})
            })
            .collect(),
        DomainKeys::None => Vec::new(),
    };
    Ok(json!({
        "version": 1,
        "deployment": deployment,
        "domain": domain_json(&view.row),
        "revision": view.revision,
        "definition": {
            "revision": view.definition.revision,
            "digest": view.definition.digest,
            "created_at_ms": view.definition.created_at_ms,
            "values": definition,
        },
        "asset": view.asset.as_ref().map(|asset| json!({
            "asset": asset.asset,
            "domain": asset.domain,
            "managed_by": asset.managed_by,
        })),
        "keys": keys,
        "next_after": view.next_after,
        "now_ms": view.now_ms,
    }))
}

fn changed_json(changed: &MembershipChanged, deployment: Json, reason: Option<&str>) -> Json {
    let mut out = json!({
        "version": 1,
        "deployment": deployment,
        "domain": domain_json(&changed.domain),
        "changed": changed.changed(),
        "added": changed.added,
        "reintroduced": changed.reintroduced,
        "retired": changed.retired,
        "unchanged": changed.unchanged,
    });
    if let Some(reason) = reason {
        out["reason"] = json!(reason);
    }
    out
}

/// The span `--partition`, `--partitions` or `--last` names (at most one),
/// else every member.
fn span(args: &mut Args) -> Result<Span> {
    let key = args.values.remove("--partition");
    let range = args.values.remove("--partitions");
    let last = args.number::<u32>("--last")?;
    Ok(match (key, range, last) {
        (None, None, None) => Span::All,
        (Some(key), None, None) => Span::Keys(vec![key]),
        (None, Some(range), None) => {
            let (first, last) = range.split_once("..").ok_or(Error::Usage)?;
            if first.is_empty() || last.is_empty() {
                return Err(Error::Usage);
            }
            Span::Range {
                first: first.to_owned(),
                last: last.to_owned(),
            }
        }
        (None, None, Some(n)) => Span::Last(n),
        _ => return Err(Error::Usage),
    })
}

fn status_json(found: &AssetStatus, deployment: Json) -> Json {
    let slices: Vec<Json> = found
        .slices
        .iter()
        .map(|slice| {
            let mut out = json!({
                "key": slice.key,
                "status": slice.status.as_str(),
                "standing": slice.standing.as_str(),
                "state": slice.state.as_str(),
            });
            if let Some(reason) = slice.reason {
                out["reason"] = json!(reason);
            }
            if let Some(window) = &slice.window {
                out["window"] = json!({"start_s": window.start_s, "end_s": window.end_s});
            }
            if let Some(record) = &slice.record {
                out["record"] = json!({
                    "commit": record.commit,
                    "run": record.run,
                    "task": record.task,
                    "coverage": record.coverage.as_str(),
                    "accepted_at_ms": record.accepted_at_ms,
                    "size": record.size,
                    "digest": record.digest,
                });
            }
            if !slice.changed.is_empty() {
                out["changed"] = slice
                    .changed
                    .iter()
                    .map(|change| {
                        json!({
                            "parameter": change.parameter,
                            "asset": change.asset,
                            "key": change.key,
                            "pinned": change.pinned,
                            "current": change.current,
                        })
                    })
                    .collect();
            }
            if !slice.producers.is_empty() {
                out["producers"] = slice
                    .producers
                    .iter()
                    .map(|p| json!({"run": p.run, "task": p.task, "reserved": p.reserved}))
                    .collect();
            }
            out
        })
        .collect();
    let counts: serde_json::Map<String, Json> = found
        .counts
        .iter()
        .map(|(status, count)| (status.as_str().to_owned(), json!(count)))
        .collect();
    json!({
        "version": 1,
        "deployment": deployment,
        "asset": found.asset,
        "domain": domain_json(&found.domain),
        "revision": found.revision,
        "slices": slices,
        "counts": counts,
        "next_after": found.next_after,
        "open_runs_truncated": found.open_runs_truncated,
        "now_ms": found.now_ms,
    })
}

pub(super) fn command(args: Vec<OsString>) -> Result<u8> {
    let (chosen, mut args) = super::profile_args(args)?;
    if args.is_empty() {
        return Err(Error::Usage);
    }
    let verb = args.remove(0).into_string().map_err(|_| Error::Usage)?;
    let response = match verb.as_str() {
        "list" if args.iter().any(|arg| arg == "--domain" || arg == "--asset") => {
            let mut args = split(
                args,
                &["--domain", "--asset", "--revision", "--after", "--limit"],
                0,
                0,
            )?;
            let name = args.values.remove("--domain");
            let asset = args.values.remove("--asset");
            if name.is_some() == asset.is_some() {
                return Err(Error::Usage);
            }
            let revision = args.number::<i64>("--revision")?;
            let after = args.values.remove("--after");
            let limit = args.number("--limit")?.unwrap_or(MAX_DISCOVERY_PAGE);
            let profile = profile(chosen)?;
            let view = with_profile!(profile, |engine| engine
                .show_partition_domain(
                    name.as_deref(),
                    asset.as_deref(),
                    revision,
                    after.as_deref(),
                    limit,
                )
                .map_err(project_error))?
            .ok_or_else(|| not_found(name.as_deref().unwrap_or_default()))?;
            let mut out = view_json(&view, profile.describe())?;
            // The page of keys, without the definition `show` prints.
            out.as_object_mut()
                .ok_or(Error::Contract)?
                .remove("definition");
            out
        }
        "list" => {
            let mut args = split(args, &["--after", "--limit"], 0, 0)?;
            let after = args.values.remove("--after");
            let limit = args.number("--limit")?.unwrap_or(MAX_DISCOVERY_PAGE);
            let profile = profile(chosen)?;
            let rows = with_profile!(profile, |engine| engine
                .list_partition_domains(after.as_deref(), limit)
                .map_err(project_error))?;
            json!({
                "version": 1,
                "deployment": profile.describe(),
                "domains": rows.iter().map(domain_json).collect::<Vec<_>>(),
                "next_after": (rows.len() == limit as usize)
                    .then(|| rows.last().map(|row| row.name.clone())).flatten(),
            })
        }
        "show" => {
            let mut args = split(args, &["--revision"], 1, 1)?;
            let name = args.positional.remove(0);
            let revision = args.number::<i64>("--revision")?;
            let profile = profile(chosen)?;
            let view = with_profile!(profile, |engine| engine
                .show_partition_domain(Some(&name), None, revision, None, SHOW_KEYS)
                .map_err(project_error))?
            .ok_or_else(|| not_found(&name))?;
            view_json(&view, profile.describe())?
        }
        "add" | "retire" => {
            let allowed: &[&str] = if verb == "retire" { &["--reason"] } else { &[] };
            let mut args = split(args, allowed, 2, MAX_MEMBERSHIP_KEYS + 1)?;
            let reason = args.values.remove("--reason");
            if verb == "retire" {
                match &reason {
                    Some(reason) if reason.len() <= MAX_RETIRED_REASON_BYTES => {}
                    _ => return Err(Error::Usage),
                }
            }
            let domain = args.positional.remove(0);
            let keys = args.positional;
            let (add, retire) = if verb == "add" {
                (keys, Vec::new())
            } else {
                (Vec::new(), keys)
            };
            let profile = profile(chosen)?;
            let changed = with_profile!(profile, |engine| engine
                .change_membership(&domain, &add, &retire, "operator", reason.as_deref())
                .map_err(project_error))?;
            changed_json(&changed, profile.describe(), reason.as_deref())
        }
        "status" => {
            let mut args = split(
                args,
                &[
                    "--partition",
                    "--partitions",
                    "--last",
                    "--only",
                    "--after",
                    "--limit",
                ],
                1,
                1,
            )?;
            let asset = args.positional.remove(0);
            let span = span(&mut args)?;
            let only = match args.values.remove("--only") {
                Some(text) => Some(Status::parse(&text).ok_or(Error::Usage)?),
                None => None,
            };
            let after = args.values.remove("--after");
            let limit = args.number("--limit")?.unwrap_or(MAX_DISCOVERY_PAGE);
            if after.is_some() && matches!(span, Span::Last(_) | Span::Keys(_)) {
                return Err(Error::Usage);
            }
            let profile = profile(chosen)?;
            let query = StatusQuery {
                asset: &asset,
                span,
                only,
                after: after.as_deref(),
                limit,
            };
            let found = with_profile!(profile, |engine| engine
                .partition_status(&query)
                .map_err(project_error))?;
            status_json(&found, profile.describe())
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
    fn split_takes_keys_flags_and_json() {
        let parsed = split(
            args(&["customers", "a", "--json", "b", "--reason", "gone"]),
            &["--reason"],
            2,
            4,
        )
        .unwrap();
        assert_eq!(parsed.positional, ["customers", "a", "b"]);
        assert_eq!(parsed.values["--reason"], "gone");
        assert!(split(args(&["customers"]), &[], 2, 4).is_err());
        assert!(split(args(&["d", "a", "--limit", "3"]), &[], 2, 4).is_err());
        assert!(split(args(&["d", "a", "b", "c"]), &[], 2, 3).is_err());
        assert!(split(args(&["d", "a", "--json", "--json"]), &[], 2, 3).is_err());
    }

    #[test]
    fn status_takes_one_span() {
        let allowed = &["--partition", "--partitions", "--last"];
        let spanned = |list: &[&str]| span(&mut split(args(list), allowed, 1, 1).unwrap());
        assert_eq!(spanned(&["a"]).unwrap(), Span::All);
        assert_eq!(
            spanned(&["a", "--partitions", "2026-01-01..2026-01-03"]).unwrap(),
            Span::Range {
                first: "2026-01-01".into(),
                last: "2026-01-03".into()
            }
        );
        assert_eq!(spanned(&["a", "--last", "3"]).unwrap(), Span::Last(3));
        assert_eq!(
            spanned(&["a", "--partition", "eu"]).unwrap(),
            Span::Keys(vec!["eu".into()])
        );
        assert!(spanned(&["a", "--partitions", "x"]).is_err());
        assert!(spanned(&["a", "--last", "3", "--partition", "eu"]).is_err());
    }
}
